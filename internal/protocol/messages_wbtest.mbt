// Whitebox tests for the JSON half of the protocol.
//
// Everything here is pure string work, so these run offline and lock down the
// facts that were verified against the official server source: the `200` success
// code, the `String` requestId, and the error-code mapping.

///|
fn error_tag(err : @types.NacosError) -> String {
  match err {
    Transport(_) => "transport"
    Auth(_) => "auth"
    NotFound(_) => "not-found"
    Server(_, _) => "server"
    Timeout(_) => "timeout"
    Protocol(_) => "protocol"
    Snapshot(_) => "snapshot"
    Closed => "closed"
  }
}

///|
test "server check body is minimal and carries the request id" {
  assert_eq(
    server_check_body("req-1"),
    "{\"headers\":{},\"requestId\":\"req-1\"}",
  )
}

///|
test "connection setup body escapes quotes in labels" {
  let labels : Map[String, String] = Map([
    ("app", "a\"b"),
    ("zone", "cn\\north"),
  ])
  let body = connection_setup_body("r1", "0.1.0", "public", labels, None)
  // Re-parsing is the real assertion: an unescaped quote would make this raise.
  let json = parse_body(body)
  assert_eq(json_field_string(json, "clientVersion"), "0.1.0")
  assert_eq(json_field_string(json, "tenant"), "public")
  assert_eq(json_field_string(json, "requestId"), "r1")
  let parsed : Map[String, String] = match json_field(json, "labels") {
    Some(Object(fields)) => {
      let out : Map[String, String] = Map([])
      for key, value in fields {
        match value {
          String(text) => out[key] = text
          _ => ()
        }
      }
      out
    }
    _ => Map([])
  }
  assert_eq(parsed.get("app"), Some("a\"b"))
  assert_eq(parsed.get("zone"), Some("cn\\north"))
}

///|
test "connection setup omits the ability table" {
  let body = connection_setup_body("r1", "0.1.0", "", Map([]), None)
  let json = parse_body(body)
  // Absent, not null: the server must take the legacy path and stay silent
  // instead of expecting the ability handshake we do not speak.
  assert_true(json_field(json, "abilityTable") is None)
}

///|
test "empty ability table is emitted as an explicit empty object" {
  // Present-but-empty is what makes the server answer `SetupAckRequest`; a
  // `null` or an omitted field would keep it silent instead.
  let empty : Map[String, Bool] = Map([])
  let body = connection_setup_body("r1", "0.1.0", "", Map([]), Some(empty))
  let json = parse_body(body)
  match json_field(json, "abilityTable") {
    Some(Object(fields)) => assert_eq(fields.length(), 0)
    _ => fail("expected an empty abilityTable object")
  }
}

///|
test "server check response exposes connection id and ability flag" {
  let info = parse_server_check(
    "{\"resultCode\":200,\"connectionId\":\"10.0.0.1:9848_abc\",\"supportAbilityNegotiation\":true}",
  )
  assert_eq(info.connection_id, "10.0.0.1:9848_abc")
  assert_true(info.support_ability_negotiation)
}

///|
test "server check response without the flag defaults to false" {
  let info = parse_server_check("{\"resultCode\":200,\"connectionId\":\"c1\"}")
  assert_eq(info.connection_id, "c1")
  assert_false(info.support_ability_negotiation)
}

///|
test "result code 200 is success, not zero" {
  let meta = parse_response_meta("{\"resultCode\":200,\"requestId\":\"r1\"}")
  assert_true(meta.is_success())
  assert_true(meta.to_error() is None)
  assert_eq(meta.request_id, "r1")
}

///|
test "unregister maps to a transport error so callers reconnect" {
  let meta = parse_response_meta(
    "{\"resultCode\":500,\"errorCode\":301,\"message\":\"Connection is unregistered.\"}",
  )
  assert_false(meta.is_success())
  match meta.to_error() {
    Some(err) => assert_eq(error_tag(err), "transport")
    None => fail("expected an error")
  }
}

///|
test "no handler maps to a protocol error, never a retry" {
  let meta = parse_response_meta(
    "{\"resultCode\":500,\"errorCode\":302,\"message\":\"RequestHandler Not Found\"}",
  )
  match meta.to_error() {
    Some(err) => {
      assert_eq(error_tag(err), "protocol")
      assert_false(err.is_retryable())
    }
    None => fail("expected an error")
  }
}

///|
test "403 is an auth failure and 404 a not-found" {
  match
    parse_response_meta("{\"resultCode\":500,\"errorCode\":403}").to_error() {
    Some(err) => assert_eq(error_tag(err), "auth")
    None => fail("expected an error")
  }
  match
    parse_response_meta("{\"resultCode\":500,\"errorCode\":404}").to_error() {
    Some(err) => assert_eq(error_tag(err), "not-found")
    None => fail("expected an error")
  }
}

///|
test "unknown error codes fall back to a server error" {
  match
    parse_response_meta(
      "{\"resultCode\":500,\"errorCode\":500,\"message\":\"boom\"}",
    ).to_error() {
    Some(err) =>
      match err {
        Server(code, message) => {
          assert_eq(code, 500)
          assert_eq(message, "boom")
        }
        _ => fail("expected a server error")
      }
    None => fail("expected an error")
  }
}

///|
test "malformed body raises protocol instead of leaking a parse error" {
  let result : @types.NacosError? = try {
    let _ = parse_response_meta("<html>502 Bad Gateway</html>")
    None
  } catch {
    err => Some(err)
  }
  match result {
    Some(err) => assert_eq(error_tag(err), "protocol")
    None => fail("expected a protocol error")
  }
}

///|
test "truncate keeps long bodies readable" {
  let long = "x".repeat(200)
  let shortened = truncate(long, 120)
  assert_eq(shortened.length(), 121)
  assert_true(shortened.has_suffix("…"))
  assert_eq(truncate("short", 120), "short")
}

///|
test "json_escape escapes every C0 control character" {
  // Raw control characters are illegal inside a JSON string; before this they
  // went through verbatim and the server's parser rejected the whole request.
  let raw = "a" + "\u{01}" + "b" + "\u{0c}" + "c" + "\u{1f}"
  let body = "{\"v\":\"" + json_escape(raw) + "\"}"
  let json = parse_body(body)
  assert_eq(json_field_string(json, "v"), raw)
}

///|
test "json_escape leaves ordinary text and escapes quotes and backslashes" {
  let raw = "line1\nline2\t\"quoted\" \\ end"
  let body = "{\"v\":\"" + json_escape(raw) + "\"}"
  assert_eq(json_field_string(parse_body(body), "v"), raw)
}
