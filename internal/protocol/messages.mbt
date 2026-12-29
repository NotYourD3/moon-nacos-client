// The JSON half of the Nacos protocol.
//
// The envelope (`Payload`) is protobuf, but the envelope's `body` is the *JSON
// text* of the concrete request or response — `GrpcUtils.convert()` runs the
// object through Jackson and stores the resulting bytes. So everything below is
// string building and parsing; there is no per-message protobuf schema to write.
//
// Field names come from the Java classes under
// `alibaba/nacos/api/src/main/java/com/alibaba/nacos/api/remote/{request,response}`.

///|
/// `Response.resultCode` on success. Nacos does **not** use `0` here, and this
/// is not HTTP semantics — it is a plain business code that happens to read like
/// one.
const RESPONSE_CODE_SUCCESS : Int32 = 200

///|
/// `NacosException.UN_REGISTER`: the server has no record of this connection,
/// which in practice means the setup handshake never completed. Recoverable only
/// by reconnecting, so it maps to `Transport`.
const ERROR_CODE_UN_REGISTER : Int32 = 301

///|
/// `NacosException.NO_HANDLER`: `metadata.type` named a class the server does not
/// know. Never retryable — it means we sent a wrong type name.
const ERROR_CODE_NO_HANDLER : Int32 = 302

///|
/// The common part of every Nacos response, echoed back on both success and
/// failure paths.
pub(all) struct ResponseMeta {
  result_code : Int32
  error_code : Int32
  message : String
  request_id : String
}

///|
/// What `ServerCheckResponse` tells us: the connection id the server assigned,
/// and whether it understands the ability table (2.2+; older servers say false).
pub(all) struct ServerCheckInfo {
  connection_id : String
  support_ability_negotiation : Bool
}

///|
/// Escape a value for embedding in a JSON string.
///
/// Nacos only ever sees versions, tenant ids and labels here, but a label is
/// caller-supplied: a stray quote must not be able to corrupt the request.
pub fn json_escape(value : String) -> String {
  let hex = [
    "0", "1", "2", "3", "4", "5", "6", "7", "8", "9", "a", "b", "c", "d", "e", "f",
  ]
  let mut out = ""
  for ch in value {
    let code = ch.to_int()
    if ch == '"' {
      out += "\\\""
    } else if ch == '\\' {
      out += "\\\\"
    } else if ch == '\n' {
      out += "\\n"
    } else if ch == '\r' {
      out += "\\r"
    } else if ch == '\t' {
      out += "\\t"
    } else if code < 32 {
      // JSON forbids raw C0 control characters inside a string. Without this,
      // a config body or metadata value containing e.g. form feed or a NUL
      // would produce a body the server's Jackson parser rejects.
      out += "\\u00" + hex[(code >> 4) & 0xF] + hex[code & 0xF]
    } else {
      out += ch.to_string()
    }
  }
  out
}

///|
/// Render a string map as a JSON object. Keys are escaped too: a label key with a
/// quote in it would otherwise produce a body Jackson silently rejects.
pub fn json_string_map(map : Map[String, String]) -> String {
  let mut out = "{"
  let mut first = true
  for key, value in map {
    if !first {
      out += ","
    }
    first = false
    out += "\"" + json_escape(key) + "\":\"" + json_escape(value) + "\""
  }
  out + "}"
}

///|
/// Render a bool map as a JSON object, used only for the ability table.
pub fn json_bool_map(map : Map[String, Bool]) -> String {
  let mut out = "{"
  let mut first = true
  for key, value in map {
    if !first {
      out += ","
    }
    first = false
    out += "\"" +
      json_escape(key) +
      "\":" +
      (if value { "true" } else { "false" })
  }
  out + "}"
}

///|
/// Body of a `ServerCheckRequest`. It carries nothing but the id — this call
/// exists purely to learn the connection id and prove the link is a Nacos gRPC
/// endpoint, so the timestamp-free minimal body is exactly right.
pub fn server_check_body(request_id : String) -> String {
  "{\"headers\":{},\"requestId\":\"" + json_escape(request_id) + "\"}"
}

///|
/// Body of a `ConnectionSetupRequest`, sent as the first message on the
/// bi-directional stream.
///
/// `ability_table` decides which handshake the server runs:
///
/// - `None` — the field is omitted. The server registers the connection and
///   stays silent, which is the path every 2.x server understands (this is what
///   the official client does when the server reports `supportAbilityNegotiation
///   = false`).
/// - `Some({})` — an explicit *empty* table. The server registers the connection
///   **and** answers `SetupAckRequest`, which gives us a definite "you are
///   registered" signal instead of a sleep. An empty table is honest: we
///   implement none of the 2.2+ abilities, so legacy behaviour is what we want.
pub fn connection_setup_body(
  request_id : String,
  client_version : String,
  tenant : String,
  labels : Map[String, String],
  ability_table : Map[String, Bool]?,
) -> String {
  let mut out = "{"
  out += "\"clientVersion\":\"" + json_escape(client_version) + "\","
  out += "\"tenant\":\"" + json_escape(tenant) + "\","
  out += "\"labels\":" + json_string_map(labels) + ","
  if ability_table is Some(table) {
    out += "\"abilityTable\":" + json_bool_map(table) + ","
  }
  out += "\"headers\":{},"
  out += "\"requestId\":\"" + json_escape(request_id) + "\"}"
  out
}

///|
/// Parse a body into JSON, mapping a syntax error to `Protocol` rather than
/// letting a `ParseError` escape into the transport layer.
fn parse_body(body : String) -> Json raise @types.NacosError {
  let parsed = Some(@json.parse(body)) catch { _ => None }
  match parsed {
    Some(json) => json
    None => {
      let detail = "malformed JSON body (first 120 chars): " +
        truncate(body, 120)
      raise @types.NacosError::Protocol(detail)
    }
  }
}

///|
/// Keep error messages readable when the peer answers with an HTML page or a
/// huge dump instead of JSON.
fn truncate(text : String, limit : Int32) -> String {
  if text.length() <= limit {
    text
  } else {
    text[:limit].to_owned() + "…"
  }
}

///|
fn json_field(json : Json, key : String) -> Json? {
  if json is Object(fields) {
    fields.get(key)
  } else {
    None
  }
}

///|
fn json_field_string(json : Json, key : String) -> String {
  match json_field(json, key) {
    Some(String(text)) => text
    _ => ""
  }
}

///|
fn json_field_int(json : Json, key : String) -> Int32 {
  match json_field(json, key) {
    Some(Number(number, ..)) => number.to_int()
    _ => 0
  }
}

///|
/// Read the common response header fields. Missing fields fall back to zero /
/// empty, which is what Jackson would produce for an absent property — a
/// response with no `resultCode` at all is treated as a failure by `is_success`.
pub fn parse_response_meta(
  body : String,
) -> ResponseMeta raise @types.NacosError {
  let json = parse_body(body)
  {
    result_code: json_field_int(json, "resultCode"),
    error_code: json_field_int(json, "errorCode"),
    message: json_field_string(json, "message"),
    request_id: json_field_string(json, "requestId"),
  }
}

///|
pub fn ResponseMeta::is_success(self : ResponseMeta) -> Bool {
  self.result_code == RESPONSE_CODE_SUCCESS
}

///|
/// Translate a failed response into the error variant callers act on, or `None`
/// when the response was in fact a success.
///
/// The split matters at the call site: an `UN_REGISTER` means the connection is
/// gone and must be rebuilt, whereas a `NO_HANDLER` means we sent a wrong type
/// name and reconnecting would only repeat the mistake.
pub fn ResponseMeta::to_error(self : ResponseMeta) -> @types.NacosError? {
  if self.is_success() {
    return None
  }
  let detail = if self.message == "" {
    "server returned resultCode " + self.result_code.to_string()
  } else {
    self.message
  }
  if self.error_code == ERROR_CODE_UN_REGISTER {
    Some(@types.NacosError::Transport("connection is unregistered: " + detail))
  } else if self.error_code == ERROR_CODE_NO_HANDLER {
    Some(
      @types.NacosError::Protocol(
        "server has no handler for this request type: " + detail,
      ),
    )
  } else {
    match self.error_code {
      403 => Some(@types.NacosError::Auth(detail))
      404 => Some(@types.NacosError::NotFound(detail))
      _ => Some(@types.NacosError::Server(self.error_code, detail))
    }
  }
}

///|
/// Parse a `ServerCheckResponse`: the connection id plus whether the server
/// supports ability negotiation.
pub fn parse_server_check(
  body : String,
) -> ServerCheckInfo raise @types.NacosError {
  let json = parse_body(body)
  let support = match json_field(json, "supportAbilityNegotiation") {
    Some(True) => true
    _ => false
  }
  {
    connection_id: json_field_string(json, "connectionId"),
    support_ability_negotiation: support,
  }
}

///|
/// Parse a `SetupAckRequest`. It only ever tells us "the server finished
/// registering you", so its payload is not interesting — but a body that is not
/// JSON at all still signals a broken peer, hence the validation.
pub fn parse_setup_ack(body : String) -> Unit raise @types.NacosError {
  let _ = parse_body(body)
}
