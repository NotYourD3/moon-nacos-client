// Whitebox tests for the config-centre protocol.
//
// Field names and codes here are pinned to
// `alibaba/nacos/api/.../config/remote/{request,response}` — if a test in this
// file starts failing after a field rename, that is the point: the server
// deserializes by field name and would have silently ignored ours.

///|
fn sample_key() -> @types.ConfigKey {
  @types.ConfigKey::new("application.yaml")
}

///|
test "query body carries the three-part key and omits an empty tenant" {
  let body = config_query_body("r1", sample_key(), "", "")
  let json = parse_body(body)
  assert_eq(json_field_string(json, "dataId"), "application.yaml")
  assert_eq(json_field_string(json, "group"), "DEFAULT_GROUP")
  assert_eq(json_field_string(json, "requestId"), "r1")
  // Absent, not empty: Nacos reads both as the public namespace, but sending
  // the field empty would differ from the Java client for no gain.
  assert_true(json_field(json, "tenant") is None)
  assert_true(json_field(json, "tag") is None)
  assert_true(json_field(json, "localMd5") is None)
}

///|
test "query body includes tenant and localMd5 when set" {
  let key = sample_key().with_tenant("dev-ns")
  let body = config_query_body("r2", key, "gray", "abc123")
  let json = parse_body(body)
  assert_eq(json_field_string(json, "tenant"), "dev-ns")
  assert_eq(json_field_string(json, "tag"), "gray")
  assert_eq(json_field_string(json, "localMd5"), "abc123")
}

///|
test "publish body omits casMd5 when there is no precondition" {
  let plain = parse_body(config_publish_body("r1", sample_key(), "a=1", ""))
  assert_true(json_field(plain, "casMd5") is None)
}

///|
test "publish body carries casMd5 verbatim when set" {
  // The server compares only when the digest is non-blank
  // (`ConfigPublishRequestHandler`, 2.4.3), so an empty string must never be
  // emitted as if it were a precondition — it would read as "skip the check".
  let cas = parse_body(
    config_publish_body("r3", sample_key(), "a=1", "deadbeef"),
  )
  assert_eq(json_field_string(cas, "casMd5"), "deadbeef")
}

///|
test "publish body escapes content so multi-line configs survive" {
  let content = "server:\n  port: 8080\n  note: \"quoted\"\n"
  let body = config_publish_body("r1", sample_key(), content, "")
  // The literal newline must not appear raw inside the JSON string.
  assert_false(body.contains("\"content\":\"server:\n"))
  let json = parse_body(body)
  assert_eq(json_field_string(json, "content"), content)
}

///|
test "remove body is a key and nothing else" {
  let body = config_remove_body("r9", sample_key(), "")
  let json = parse_body(body)
  assert_eq(json_field_string(json, "dataId"), "application.yaml")
  assert_eq(json_field_string(json, "requestId"), "r9")
  assert_true(json_field(json, "tag") is None)
}

///|
test "batch listen body lists every context with its md5" {
  let items : Array[ConfigListenItem] = [
    { key: @types.ConfigKey::new("a.yaml"), md5: "", },
    { key: @types.ConfigKey::new("b.yaml").with_tenant("ns1"), md5: "11", },
  ]
  let body = config_batch_listen_body("r5", true, items)
  let json = parse_body(body)
  assert_true(json_field(json, "listen") is Some(True))
  let contexts = match json_field(json, "configListenContexts") {
    Some(Array(list)) => list
    _ => abort("configListenContexts missing")
  }
  assert_eq(contexts.length(), 2)
  assert_eq(json_field_string(contexts[0], "dataId"), "a.yaml")
  assert_eq(json_field_string(contexts[0], "md5"), "")
  assert_eq(json_field_string(contexts[1], "tenant"), "ns1")
  assert_eq(json_field_string(contexts[1], "md5"), "11")
}

///|
test "unsubscribe sends listen=false" {
  let items : Array[ConfigListenItem] = [{ key: sample_key(), md5: "x", }]
  let json = parse_body(config_batch_listen_body("r6", false, items))
  assert_true(json_field(json, "listen") is Some(False))
}

///|
test "a 200 query response yields content and md5" {
  let meta : ResponseMeta = {
    result_code: 200,
    error_code: 0,
    message: "",
    request_id: "r1",
  }
  let body = "{\"content\":\"a=1\",\"md5\":\"0cc175b9c0f1b6a831c399e269772661\",\"contentType\":\"text\"}"
  let value = parse_config_query_response(meta, body)
  assert_true(value is Some(_))
  match value {
    Some(found) => {
      assert_eq(found.content, "a=1")
      assert_eq(found.md5, "0cc175b9c0f1b6a831c399e269772661")
      assert_eq(found.content_type, "text")
    }
    None => abort("expected a value")
  }
}

///|
test "a 300 query response is absent, not an error" {
  let meta : ResponseMeta = {
    result_code: 300,
    error_code: 0,
    message: "config data not exist",
    request_id: "r1",
  }
  let value = parse_config_query_response(meta, "{\"content\":\"\"}")
  assert_true(value is None)
}

///|
test "not-found arrives as errorCode 300 on the failure path" {
  // What a live 2.4.3 server actually sends: resultCode 500 with errorCode 300.
  // Checking resultCode alone — the obvious reading of `CONFIG_NOT_FOUND = 300`
  // — misses this and turns every read of an unwritten key into an exception.
  let meta : ResponseMeta = {
    result_code: 500,
    error_code: 300,
    message: "config data not exist",
    request_id: "r1",
  }
  assert_true(meta.is_config_not_found())
  assert_true(parse_config_query_response(meta, "{}") is None)
}

///|
test "a genuine server error is not mistaken for not-found" {
  let meta : ResponseMeta = {
    result_code: 500,
    error_code: 500,
    message: "boom",
    request_id: "r1",
  }
  assert_false(meta.is_config_not_found())
}

///|
test "a 500 query response raises Server, not absent" {
  let meta : ResponseMeta = {
    result_code: 500,
    error_code: 500,
    message: "boom",
    request_id: "r1",
  }
  let raised = try {
    let _ = parse_config_query_response(meta, "{}")
    false
  } catch {
    @types.NacosError::Server(_, message) => message == "boom"
    _ => false
  }
  assert_true(raised)
}

///|
test "changedConfigs are read back as keys" {
  let body = "{\"changedConfigs\":[{\"dataId\":\"a.yaml\",\"group\":\"G\",\"tenant\":\"\"}," +
    "{\"dataId\":\"b.yaml\",\"group\":\"G2\",\"tenant\":\"ns\"}],\"resultCode\":200}"
  let changed = parse_changed_configs(body)
  assert_eq(changed.length(), 2)
  assert_eq(changed[0].data_id, "a.yaml")
  assert_eq(changed[1].group, "G2")
  assert_eq(changed[1].tenant, "ns")
}

///|
test "an empty changedConfigs list means nothing changed" {
  assert_eq(parse_changed_configs("{\"changedConfigs\":[]}").length(), 0)
  // A server that omits the field entirely is the same answer.
  assert_eq(parse_changed_configs("{\"resultCode\":200}").length(), 0)
}

///|
test "a change notification decodes to its key" {
  let body = "{\"dataId\":\"application.yaml\",\"group\":\"DEFAULT_GROUP\"," +
    "\"tenant\":\"\",\"module\":\"config\",\"requestId\":\"p1\"}"
  let key = parse_config_change_notify(body)
  match key {
    Some(found) => {
      assert_eq(found.data_id, "application.yaml")
      assert_eq(found.group, "DEFAULT_GROUP")
      // An empty tenant in the push stays empty rather than becoming absent,
      // so it compares equal to a public-namespace subscription.
      assert_eq(found.tenant, "")
    }
    None => abort("expected a key")
  }
}

///|
test "a notification without a dataId is not a config change" {
  let key = parse_config_change_notify("{\"requestId\":\"p1\"}")
  assert_true(key is None)
}

///|
test "only ConfigChangeNotifyRequest routes to the config listener" {
  assert_true(is_config_change_notify("ConfigChangeNotifyRequest"))
  assert_false(is_config_change_notify("ConfigChangeBatchListenResponse"))
  assert_false(is_config_change_notify("NamingPushRequest"))
}
