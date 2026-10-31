///|
/// The HTTP/OpenAPI port a Nacos server listens on by default.
pub let default_http_port : Int32 = 8848

///|
/// Nacos derives its gRPC port by adding this offset to the HTTP port — 8848
/// becomes 9848 — and a 2.x client must dial that second port for the
/// long-lived connection that carries both requests and server push.
pub let grpc_port_offset : Int32 = 1000

///|
/// One Nacos server endpoint, given as its **HTTP** port. The gRPC port is
/// derived with `grpc_port`, so callers never have to remember the offset.
pub(all) struct ServerAddr {
  host : String
  port : Int32
}

///|
/// Parse `host:port`, `host` (defaulting to 8848), or a bare `host:8848`.
///
/// IPv6 literals are not accepted in this form — wrap the address in the
/// `host:port` shape with brackets, or construct `ServerAddr` directly.
pub fn ServerAddr::parse(raw : String) -> ServerAddr raise NacosError {
  let text = raw.trim().to_owned()
  if text == "" {
    raise NacosError::Transport("empty server address")
  }
  let parts = text.split(":").to_array()
  match parts.length() {
    1 => { host: parts[0].to_owned(), port: default_http_port, }
    2 => {
      let host = parts[0].to_owned()
      if host == "" {
        raise NacosError::Transport("missing host in server address: " + raw)
      }
      let parsed : Int32? = Some(@string.parse_int(parts[1])) catch {
        _ => None
      }
      let port = match parsed {
        Some(p) =>
          if p > 0 && p <= 65535 {
            p
          } else {
            raise NacosError::Transport("port out of range: " + raw)
          }
        None =>
          raise NacosError::Transport("bad port in server address: " + raw)
      }
      { host, port, }
    }
    _ => raise NacosError::Transport("unsupported server address: " + raw)
  }
}

///|
/// The base URL for Nacos HTTP APIs, e.g. `http://127.0.0.1:8848/nacos`.
///
/// Login is the one place a gRPC-only client still needs HTTP, and the default
/// servlet context path is `/nacos` (2.x and 3.x both keep it).
pub fn ServerAddr::http_base(
  self : ServerAddr,
  context_path : String,
) -> String {
  "http://" + self.host + ":" + self.port.to_string() + context_path
}

///|
/// The port to dial for the gRPC long connection: the HTTP port plus 1000.
pub fn ServerAddr::grpc_port(self : ServerAddr) -> Int32 {
  self.port + grpc_port_offset
}

///|
/// `host:port`, for logs and error messages.
pub fn ServerAddr::to_string(self : ServerAddr) -> String {
  self.host + ":" + self.port.to_string()
}

///|
/// How the client authenticates. Nacos deployments often run without auth, so
/// `NoAuth` is the default and login is skipped entirely.
pub(all) enum AuthKind {
  NoAuth
  UsernamePassword(String, String)
}

///|
/// Everything the client needs to reach a cluster and behave itself while
/// doing so. Immutable: every `with_*` returns a new value.
pub(all) struct NacosOptions {
  servers : Array[ServerAddr]
  namespace_id : String
  /// Servlet context path of the server's HTTP API, used for login.
  context_path : String
  auth : AuthKind
  request_timeout_ms : Int32
  connect_timeout_ms : Int32
  reconnect_initial_ms : Int32
  reconnect_max_ms : Int32
}

///|
/// Defaults tuned for a local or single-node Nacos: 3s per request, 5s to
/// connect, and a reconnect curve from 0.5s to 30s.
pub fn NacosOptions::new(servers : Array[ServerAddr]) -> NacosOptions {
  {
    servers,
    namespace_id: "",
    context_path: "/nacos",
    auth: NoAuth,
    request_timeout_ms: 3000,
    connect_timeout_ms: 5000,
    reconnect_initial_ms: 500,
    reconnect_max_ms: 30000,
  }
}

///|
/// Parse a list of `host[:port]` strings in one go.
pub fn NacosOptions::from_server_strings(
  raw : Array[String],
) -> NacosOptions raise NacosError {
  let servers : Array[ServerAddr] = []
  for item in raw {
    servers.push(ServerAddr::parse(item))
  }
  if servers.is_empty() {
    raise NacosError::Transport("at least one server address is required")
  }
  NacosOptions::new(servers)
}

///|
pub fn NacosOptions::with_namespace(
  self : NacosOptions,
  namespace_id : String,
) -> NacosOptions {
  { ..self, namespace_id, }
}

///|
/// Override the HTTP context path. Only needed when the server is deployed with
/// a non-default `server.servlet.contextPath`.
pub fn NacosOptions::with_context_path(
  self : NacosOptions,
  context_path : String,
) -> NacosOptions {
  { ..self, context_path, }
}

///|
pub fn NacosOptions::with_auth(
  self : NacosOptions,
  username : String,
  password : String,
) -> NacosOptions {
  { ..self, auth: UsernamePassword(username, password), }
}

///|
pub fn NacosOptions::with_timeouts(
  self : NacosOptions,
  request_timeout_ms~ : Int32,
  connect_timeout_ms~ : Int32,
) -> NacosOptions {
  { ..self, request_timeout_ms, connect_timeout_ms, }
}

///|
pub fn NacosOptions::with_reconnect(
  self : NacosOptions,
  initial_ms~ : Int32,
  max_ms~ : Int32,
) -> NacosOptions {
  { ..self, reconnect_initial_ms: initial_ms, reconnect_max_ms: max_ms, }
}
