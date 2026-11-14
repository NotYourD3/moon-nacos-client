///|
test "health check body needs nothing but the request id" {
  let body = parse_body(health_check_body("r-1"))
  assert_eq(json_field_string(body, "requestId"), "r-1")
  assert_true(json_field(body, "headers") is Some(_))
}

///|
test "control responses echo the request id and report 200" {
  for
    response in [
      client_detection_response_body("abc"),
      connect_reset_response_body("abc"),
    ] {
    let body = parse_body(response)
    // Echoing matters: the server matches the answer to the request it sent,
    // and an invented id is dropped on the floor.
    assert_eq(json_field_string(body, "requestId"), "abc")
    assert_eq(json_field_int(body, "resultCode"), 200)
  }
}

///|
test "a reset with no preference yields an empty host, not an error" {
  let hint = parse_connect_reset(
    "{\"connectionId\":\"c1\",\"requestId\":\"r1\"}",
  )
  assert_eq(hint.connection_id, "c1")
  assert_eq(hint.server_host, "")
  assert_eq(hint.server_port, 0)
}

///|
test "a reset can name the server to switch to" {
  let hint = parse_connect_reset(
    "{\"connectionId\":\"c1\",\"serverIp\":\"10.0.0.7\",\"serverPort\":\"8848\",\"requestId\":\"r1\"}",
  )
  assert_eq(hint.server_host, "10.0.0.7")
  assert_eq(hint.server_port, 8848)
}

///|
test "a numeric serverPort is accepted, a broken one becomes no preference" {
  // The Java field is a String, so a well-behaved server sends a string — but
  // treating a number as "no hint" would silently send us back to the same
  // server the reset was trying to move us off.
  let numeric = parse_connect_reset("{\"serverIp\":\"a\",\"serverPort\":8848}")
  assert_eq(numeric.server_port, 8848)

  let broken = parse_connect_reset("{\"serverIp\":\"a\",\"serverPort\":\"\"}")
  assert_eq(broken.server_port, 0)

  let out_of_range = parse_connect_reset(
    "{\"serverIp\":\"a\",\"serverPort\":\"70000\"}",
  )
  assert_eq(out_of_range.server_port, 0)
}

///|
test "control messages are recognised and business pushes are not" {
  assert_true(is_control_message("ClientDetectionRequest"))
  assert_true(is_control_message("ConnectResetRequest"))
  assert_true(is_control_message("SetupAckRequest"))
  // Both of these ride the same stream and must reach the caller.
  assert_false(is_control_message("ConfigChangeNotifyRequest"))
  assert_false(is_control_message("NamingPushRequest"))
}

///|
test "request_id_of reads the echoed id" {
  assert_eq(request_id_of("{\"requestId\":\"r9\"}"), "r9")
  assert_eq(request_id_of("{}"), "")
}

///|
test "a config change notification expects an ack" {
  // Found the hard way against a live server: without this reply Nacos logs
  // `Push fail`, re-queues the notification and redelivers it on a widening
  // interval. The client sees one change three times and cannot tell why.
  assert_eq(
    response_type_for("ConfigChangeNotifyRequest"),
    Some("ConfigChangeNotifyResponse"),
  )
  assert_eq(
    response_type_for("ClientDetectionRequest"),
    Some("ClientDetectionResponse"),
  )
  assert_eq(
    response_type_for("ConnectResetRequest"),
    Some("ConnectResetResponse"),
  )
  // A push nobody asked to acknowledge must not be answered: inventing a
  // response type for it would send the server a message it cannot route.
  assert_true(response_type_for("NamingPushRequest") is None)
  assert_true(response_type_for("Garbage") is None)
}

///|
test "every acknowledgement carries the same success envelope" {
  let body = parse_body(acknowledgement_body("r-7"))
  assert_eq(json_field_string(body, "requestId"), "r-7")
  assert_eq(json_field_int(body, "resultCode"), 200)
  assert_eq(json_field_int(body, "errorCode"), 0)
}

///|
test "every server-started request with a response class is answered" {
  // Grepped from the 2.x server push sites: an unanswered push is retried on a
  // widening interval, which shows up as duplicate deliveries rather than an
  // error. The naming notification is the one that carries data we want, and it
  // is the easiest to mistake for fire-and-forget.
  assert_eq(
    response_type_for("NotifySubscriberRequest"),
    Some("NotifySubscriberResponse"),
  )
  assert_eq(
    response_type_for("ConfigChangeNotifyRequest"),
    Some("ConfigChangeNotifyResponse"),
  )
  // A push that needs nothing back. Nothing in 2.x is like this today; the arm
  // exists so the dispatcher does not have to guess.
  assert_true(response_type_for("SomeFuturePush") is None)
}
