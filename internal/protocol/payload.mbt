///|
/// The routing header of a Nacos payload.
///
/// `type` is the *simple class name* of the request or response on the server
/// side (`"ConfigQueryRequest"`, `"InstanceRequest"`, …) and is what the server
/// uses to pick the deserialization target — the body itself carries no type
/// information, so getting this string wrong is the difference between a working
/// call and `Unknown payload type`.
pub(all) struct Metadata {
  type_ : String
  client_ip : String
  headers : Map[String, String]
}

///|
/// Encode a `Metadata` message. Proto3 omits empty scalars, and so do we: a blank
/// `type` must not be written as an empty string, because the server would then
/// look up an empty class name instead of missing the field entirely.
pub fn Metadata::encode(self : Metadata) -> Bytes {
  let w = @proto.PbWriter::new()
  if self.type_ != "" {
    w.string_(3, self.type_)
  }
  if self.client_ip != "" {
    w.string_(8, self.client_ip)
  }
  for key, value in self.headers {
    w.map_string_string(7, key, value)
  }
  w.to_bytes()
}

///|
pub fn Metadata::decode(body : Bytes) -> Metadata raise @proto.PbError {
  let r = @proto.PbReader::new(body)
  let mut type_ = ""
  let mut client_ip = ""
  let headers : Map[String, String] = Map([])
  while !r.eof() {
    match r.read_tag() {
      (3, LengthDelim) => type_ = r.read_string()
      (8, LengthDelim) => client_ip = r.read_string()
      (7, LengthDelim) => {
        let (key, value) = r.read_map_string_string()
        headers[key] = value
      }
      (_, wire) => r.skip(wire)
    }
  }
  { type_, client_ip, headers, }
}

///|
/// `google.protobuf.Any` as Nacos actually uses it.
///
/// The field is `Any`, but the value is **JSON text**, not a serialized protobuf
/// message: `GrpcUtils.convert` runs the request through Jackson and stores the
/// resulting bytes. `type_url` is left empty by every Nacos client, including the
/// Java one, so we do the same and never emit field 1.
pub(all) struct AnyBody {
  type_url : String
  value : Bytes
}

///|
pub fn AnyBody::encode(self : AnyBody) -> Bytes {
  let w = @proto.PbWriter::new()
  if self.type_url != "" {
    w.string_(1, self.type_url)
  }
  if self.value.length() > 0 {
    w.bytes_(2, self.value)
  }
  w.to_bytes()
}

///|
pub fn AnyBody::decode(body : Bytes) -> AnyBody raise @proto.PbError {
  let r = @proto.PbReader::new(body)
  let mut type_url = ""
  let mut value = b""
  while !r.eof() {
    match r.read_tag() {
      (1, LengthDelim) => type_url = r.read_string()
      (2, LengthDelim) => value = r.read_bytes()
      (_, wire) => r.skip(wire)
    }
  }
  { type_url, value, }
}

///|
/// The envelope Nacos sends and receives: routing metadata plus the JSON body.
pub(all) struct Payload {
  metadata : Metadata?
  body : AnyBody?
}

///|
pub fn Payload::encode(self : Payload) -> Bytes {
  let w = @proto.PbWriter::new()
  if self.metadata is Some(metadata) {
    w.message_(2, metadata.encode())
  }
  if self.body is Some(any_body) {
    w.message_(3, any_body.encode())
  }
  w.to_bytes()
}

///|
pub fn Payload::decode(body : Bytes) -> Payload raise @proto.PbError {
  let r = @proto.PbReader::new(body)
  let mut metadata : Metadata? = None
  let mut any_body : AnyBody? = None
  while !r.eof() {
    match r.read_tag() {
      (2, LengthDelim) => metadata = Some(Metadata::decode(r.read_len_delim()))
      (3, LengthDelim) => any_body = Some(AnyBody::decode(r.read_len_delim()))
      (_, wire) => r.skip(wire)
    }
  }
  { metadata, body: any_body, }
}

///|
/// Build the payload for one request: the JSON body plus the type name the server
/// dispatches on.
pub fn Payload::request(
  type_name : String,
  json_body : Bytes,
  headers : Map[String, String],
  client_ip : String,
) -> Payload {
  {
    metadata: Some({ type_: type_name, client_ip, headers, }),
    body: Some({ type_url: "", value: json_body, }),
  }
}

///|
/// The type name carried in the metadata, or `""` when the field is absent. An
/// absent metadata block means the peer sent something Nacos never sends, so
/// callers treat `""` as a protocol error rather than a valid type.
pub fn Payload::type_name(self : Payload) -> String {
  match self.metadata {
    Some(metadata) => metadata.type_
    None => ""
  }
}

///|
/// The JSON body as raw bytes, or `b""` when absent.
pub fn Payload::json_body(self : Payload) -> Bytes {
  match self.body {
    Some(any_body) => any_body.value
    None => b""
  }
}

///|
/// The JSON body decoded as text. Nacos always sends UTF-8 JSON here, so a
/// decode failure means the peer sent something that is not a Nacos payload.
pub fn Payload::json_text(self : Payload) -> String raise @types.NacosError {
  let bytes = self.json_body()
  @utf8.decode(bytes) catch {
    _ => raise @types.NacosError::Protocol("payload body is not valid UTF-8")
  }
}
