// Connection-control messages: the ones the *server* starts.
//
// Everything else in this package is a request we send and a reply we parse.
// These four travel the other way — the server pushes them on the
// bi-directional stream and expects the client to answer on the same stream.
// A client that ignores them looks alive at the socket level and dead at the
// protocol level, which is the worst of both:
//
//   ClientDetectionRequest  "are you still there?"        — must answer
//   ConnectResetRequest     "drop this connection, try X" — must answer, then reconnect
//   HealthCheckRequest      we send it; it is the only thing that keeps the
//                           server from ejecting an idle connection
//   SetupAckRequest         "you are registered"          — informational
//
// The ejects are real: `RuntimeConnectionEjector.KEEP_ALIVE_TIME` is 20s, and
// `lastActiveTime` is only refreshed when the server *receives* a payload. A
// client that opens a connection and then only listens goes silent, and the
// server drops it while our side still believes the link is up.

///|
/// How long the server tolerates silence before ejecting a connection
/// (`RuntimeConnectionEjector.KEEP_ALIVE_TIME = 20000L`).
///
/// Public because the heartbeat interval is derived from it and a caller
/// running against a patched server may need to explain the margin.
pub let server_keep_alive_ms : Int32 = 20000

///|
/// Body of a `HealthCheckRequest`.
///
/// The server answers it before its registration check, so it works on a
/// connection that has not finished setting up — same property as
/// `ServerCheckRequest`, which is why it is safe to use as a liveness probe.
pub fn health_check_body(request_id : String) -> String {
  "{\"headers\":{},\"requestId\":\"" + json_escape(request_id) + "\"}"
}

///|
/// The minimal success envelope the client sends back for a server-started
/// request.
///
/// The `requestId` is echoed rather than invented: the server correlates the
/// answer with the request it sent, and a fresh id would be answered into the
/// void. `resultCode` is 200 because that is `Response`'s default and the one
/// value the server treats as success.
fn control_response_body(request_id : String) -> String {
  "{\"resultCode\":" +
  RESPONSE_CODE_SUCCESS.to_string() +
  ",\"errorCode\":0,\"requestId\":\"" +
  json_escape(request_id) +
  "\"}"
}

///|
/// The name of the acknowledgement a server-started request expects, or `None`
/// for a push that expects silence.
///
/// This is not optional politeness. Nacos queues a push per client and waits for
/// the reply; when none arrives it logs `Push fail` and puts the notification
/// back, retrying on a widening interval. A client that treats every push as
/// fire-and-forget therefore receives each change several times — and the
/// server keeps a growing retry queue for a change that was delivered all along.
///
/// Config change notifications are the case that matters here, and they are easy
/// to miss precisely because they *do* carry data we want: the handler has to
/// answer and deliver. The same is true of `NotifySubscriberRequest`, which
/// carries the whole instance list — so "it has content" is not the test for
/// whether a reply is expected.
pub fn response_type_for(request_type : String) -> String? {
  match request_type {
    "ClientDetectionRequest" => Some("ClientDetectionResponse")
    "ConnectResetRequest" => Some("ConnectResetResponse")
    "ConfigChangeNotifyRequest" => Some("ConfigChangeNotifyResponse")
    "NotifySubscriberRequest" => Some("NotifySubscriberResponse")
    _ => None
  }
}

///|
/// The body of any acknowledgement: success, echoed request id, nothing else.
///
/// Every server-started request has the same reply shape, so the transport does
/// not need to know which one it is answering.
pub fn acknowledgement_body(request_id : String) -> String {
  control_response_body(request_id)
}

///|
/// Body of a `ClientDetectionResponse`.
pub fn client_detection_response_body(request_id : String) -> String {
  control_response_body(request_id)
}

///|
/// Body of a `ConnectResetResponse`.
///
/// Sent **before** dropping the connection, not after: the server is waiting
/// for it to decide whether the client honoured the reset or simply vanished.
pub fn connect_reset_response_body(request_id : String) -> String {
  control_response_body(request_id)
}

///|
/// Body of a `ConfigChangeNotifyResponse`.
///
/// Carries no content — the notification never did. Its entire job is to stop
/// the server retrying.
pub fn config_change_response_body(request_id : String) -> String {
  control_response_body(request_id)
}

///|
/// Where a `ConnectResetRequest` wants us to go next.
///
/// Both fields are empty when the server has no preference — it just wants this
/// connection closed (e.g. it is shutting down and its peer should take over).
/// `server_port` is a **string** in the Java class, so a server that sends a
/// number would parse to 0 here; the caller treats 0 as "no preference" rather
/// than dialling port 0.
pub(all) struct ConnectResetHint {
  connection_id : String
  server_host : String
  server_port : Int32
}

///|
/// Parse a `ConnectResetRequest`.
///
/// An empty `server_host` is the normal "just reconnect" case; do not treat it
/// as a parse failure.
pub fn parse_connect_reset(
  body : String,
) -> ConnectResetHint raise @types.NacosError {
  let json = parse_body(body)
  let port_text = match json_field(json, "serverPort") {
    Some(String(text)) => text
    // Jackson would fail to bind a number into a String field, but a server is
    // free to be lenient; accept it rather than losing the hint.
    Some(Number(number, ..)) => number.to_int().to_string()
    _ => ""
  }
  let port : Int32 = if port_text == "" {
    0
  } else {
    let parsed : Int32? = Some(@string.parse_int(port_text)) catch { _ => None }
    match parsed {
      Some(value) if value > 0 && value <= 65535 => value
      _ => 0
    }
  }
  {
    connection_id: json_field_string(json, "connectionId"),
    server_host: json_field_string(json, "serverIp"),
    server_port: port,
  }
}

///|
/// Whether a pushed message is connection plumbing rather than business data.
///
/// The push stream carries config notifications and service-instance pushes on
/// the same channel, so the dispatcher has to tell three things apart: control
/// messages it must answer, business pushes the caller wants, and noise.
pub fn is_control_message(type_name : String) -> Bool {
  type_name == "ClientDetectionRequest" ||
  type_name == "ConnectResetRequest" ||
  type_name == "HealthCheckResponse" ||
  type_name == "SetupAckRequest"
}

///|
/// The request id a control message carries, so the answer can echo it.
pub fn request_id_of(body : String) -> String raise @types.NacosError {
  json_field_string(parse_body(body), "requestId")
}
