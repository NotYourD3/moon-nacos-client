///|
test "metadata round-trips through protobuf" {
  let metadata : Metadata = {
    type_: "ConfigQueryRequest",
    client_ip: "10.0.0.1",
    headers: Map([("accessToken", "abc"), ("appName", "demo")]),
  }
  let back = Metadata::decode(metadata.encode())
  assert_eq(back.type_, "ConfigQueryRequest")
  assert_eq(back.client_ip, "10.0.0.1")
  assert_eq(back.headers.get("accessToken"), Some("abc"))
  assert_eq(back.headers.get("appName"), Some("demo"))
  assert_eq(back.headers.length(), 2)
}

///|
test "payload round-trips with a json body" {
  let json = b"{\"dataId\":\"a\",\"group\":\"g\"}"
  let payload = Payload::request(
    "ConfigQueryRequest",
    json,
    Map([]),
    "10.0.0.1",
  )
  let back = Payload::decode(payload.encode())
  assert_eq(back.type_name(), "ConfigQueryRequest")
  assert_eq(back.json_body(), json)
}

///|
test "payload uses the field numbers nacos expects" {
  // metadata = 2, body = 3 at the top level; type = 3 inside metadata. These are
  // the numbers from nacos_grpc_service.proto and nothing else will decode.
  let payload = Payload::request("X", b"{}", Map([]), "1.1.1.1")
  let reader = @proto.PbReader::new(payload.encode())
  let (first_field, first_wire) = reader.read_tag()
  assert_eq(first_field, 2)
  assert_true(first_wire is LengthDelim)
  let metadata = Metadata::decode(reader.read_len_delim())
  assert_eq(metadata.type_, "X")
  let (second_field, _) = reader.read_tag()
  assert_eq(second_field, 3)
}

///|
test "empty scalars are omitted instead of written blank" {
  let metadata : Metadata = { type_: "", client_ip: "", headers: Map([]), }
  assert_eq(metadata.encode().length(), 0)
}

///|
test "type_url is never emitted" {
  let payload = Payload::request("T", b"{}", Map([]), "")
  match payload.body {
    Some(any_body) => assert_eq(any_body.type_url, "")
    None => fail("body missing")
  }
}

///|
test "unknown fields are skipped rather than rejected" {
  let writer = @proto.PbWriter::new()
  writer.string_(1, "field we do not know")
  writer.message_(
    2,
    ({ type_: "T", client_ip: "", headers: Map([]), } : Metadata).encode(),
  )
  let payload = Payload::decode(writer.to_bytes())
  assert_eq(payload.type_name(), "T")
}

///|
test "a payload without metadata reports an empty type name" {
  let payload : Payload = { metadata: None, body: None, }
  assert_eq(payload.type_name(), "")
  assert_eq(payload.json_body().length(), 0)
}

///|
test "response payloads decode the same way as requests" {
  // The server answers with the same envelope: JSON body, type = response class
  // name (e.g. ConfigQueryResponse). Nothing on the wire distinguishes the two
  // directions, so a single decoder must handle both.
  let writer = @proto.PbWriter::new()
  writer.message_(
    2,
    (
      { type_: "ConfigQueryResponse", client_ip: "", headers: Map([]), } :
      Metadata).encode(),
  )
  writer.message_(
    3,
    ({ type_url: "", value: b"{\"resultCode\":200}", } : AnyBody).encode(),
  )
  let payload = Payload::decode(writer.to_bytes())
  assert_eq(payload.type_name(), "ConfigQueryResponse")
  assert_eq(payload.json_body(), b"{\"resultCode\":200}")
}
