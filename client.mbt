// The client facade.
//
// Two shape decisions are visible here and both leak from MoonBit's structured
// concurrency, so they are worth stating rather than hiding:
//
// - `connect` takes a **task group**. The connection needs a task reading frames
//   off the socket for as long as it lives, and MoonBit has no unstructured
//   spawn — the group is the only thing that can own that task. The consequence
//   is that a client must not outlive the group that created it.
// - `close` returns immediately but does not unblock the reader. See
//   `Connection::close` and `docs/DESIGN.md` §9.1: after closing, the enclosing
//   `with_task_group` still waits for the server's side to drop. Callers that
//   need a prompt exit should not put the client inside a group they must return
//   from.

///|
/// Re-exported so callers can name the types the API uses without importing the
/// internal packages.
pub type ConfigKey = @types.ConfigKey

///|
pub type ConfigValue = @types.ConfigValue

///|
pub type NacosError = @types.NacosError

///|
/// A connected Nacos client.
///
/// Holds one gRPC connection; every config operation goes through it. Cheap to
/// copy (all fields are references) but there is exactly one connection behind
/// it, so create one per process or per namespace, not per call.
pub struct NacosClient {
  connection : @transport.Connection
  config : @config.ConfigService
}

///|
/// Connect and complete the Nacos handshake.
///
/// `server_addr` is one **HTTP** address as you would type it in a browser —
/// `127.0.0.1:8848` — or several separated by commas for a cluster. The gRPC
/// port is derived by adding 1000; passing a gRPC port here would make the
/// client dial the wrong one.
///
/// With several addresses the client connects to the first that answers and
/// moves to the next on each reconnect, so a node that stays down is skipped
/// rather than hammered.
///
/// `username`/`password` are optional because Nacos commonly runs with auth
/// disabled. When given, they are exchanged over the HTTP login endpoint for a
/// token, and that token is attached to every gRPC request — including after a
/// reconnect, where it is fetched again because the old one may have expired.
/// A rejected login is an error rather than a silent downgrade to anonymous: on
/// a server that requires auth, an anonymous connection would succeed at the
/// handshake and then fail every read.
pub async fn[G] NacosClient::connect(
  group : @async.TaskGroup[G],
  server_addr~ : String,
  username? : String,
  password? : String,
  namespace_id? : String,
) -> NacosClient raise @types.NacosError {
  let servers : Array[@types.ServerAddr] = []
  for item in server_addr.split(",") {
    let text = item.trim().to_owned()
    if text != "" {
      servers.push(@types.ServerAddr::parse(text))
    }
  }
  if servers.is_empty() {
    raise @types.NacosError::Transport("empty server address")
  }
  let mut options = @types.NacosOptions::new(servers)
  match namespace_id {
    Some(ns) => options = options.with_namespace(ns)
    None => ()
  }
  match (username, password) {
    (Some(user), Some(secret)) => options = options.with_auth(user, secret)
    (None, None) => ()
    _ =>
      raise @types.NacosError::Auth(
        "username and password must be given together",
      )
  }
  // Login happens inside the transport, not here: the token has to be renewed
  // on every reconnect, and only the transport knows when that is.
  let connection = @transport.Connection::connect(options, group)
  let config = @config.ConfigService::new(
    connection,
    options.namespace_id,
    options.request_timeout_ms,
  )
  { connection, config, }
}

///|
/// The config-centre operations on this connection.
pub fn NacosClient::config(self : NacosClient) -> ConfigClient {
  { inner: self.config, }
}

///|
/// The server this client is talking to right now, for logs.
///
/// Empty while a reconnect is in progress. In a cluster this is the only way to
/// see which node the failover landed on.
pub fn NacosClient::server_addr(self : NacosClient) -> String {
  self.connection.current_server()
}

///|
/// Whether a connection is established at this instant.
///
/// `false` does not mean the client is broken: it reconnects on its own, and
/// requests made while disconnected wait for the link to come back rather than
/// failing immediately. Useful for health endpoints.
pub fn NacosClient::is_connected(self : NacosClient) -> Bool {
  self.connection.is_connected()
}

///|
/// How many times this client has connected. Rises on every reconnect.
pub fn NacosClient::generation(self : NacosClient) -> Int32 {
  self.connection.generation()
}

///|
/// Consecutive failed reconnect attempts; 0 while connected.
///
/// Pair this with `last_reconnect_error` for a health endpoint: a client that
/// failed once and recovered is healthy, one that has failed forty times is not,
/// and `is_connected` cannot tell them apart while both are down.
pub fn NacosClient::consecutive_failures(self : NacosClient) -> Int32 {
  self.connection.consecutive_failures()
}

///|
/// The reason the last reconnect attempt failed, or `""` if none has.
pub fn NacosClient::last_reconnect_error(self : NacosClient) -> String {
  self.connection.last_reconnect_error()
}

///|
/// Whether `close` has been called.
pub fn NacosClient::is_closed(self : NacosClient) -> Bool {
  self.connection.is_closed()
}

///|
/// Stop accepting work and release the socket. Idempotent.
///
/// Subscriptions are **not** restored by a later `connect` — they live on the
/// connection and die with it.
pub fn NacosClient::close(self : NacosClient) -> Unit {
  self.connection.close()
}

///|
/// Config-centre calls, bound to the connection the client opened.
pub struct ConfigClient {
  inner : @config.ConfigService
}

///|
/// Read a config.
///
/// `None` means the server answered and the config is not there — a normal
/// state, not an error, and the right cue to fall back to built-in defaults.
/// A network failure with a previously-read value raises instead of returning
/// `None`, so "unreachable" cannot be mistaken for "empty".
///
/// `tenant` defaults to the client's namespace when the key leaves it empty.
pub async fn ConfigClient::get_config(
  self : ConfigClient,
  key : @types.ConfigKey,
) -> @types.ConfigValue? raise @types.NacosError {
  self.inner.get_config(key)
}

///|
/// Write a config, overwriting whatever is there.
pub async fn ConfigClient::publish_config(
  self : ConfigClient,
  key : @types.ConfigKey,
  content : String,
) -> Bool raise @types.NacosError {
  self.inner.publish_config(key, content, "")
}

///|
/// Write a config only if its current md5 matches `expected_md5`.
///
/// Pass the md5 from a previous `get_config`. This is the read-modify-write arm:
/// if someone else changed the config in between, the write is rejected with an
/// error rather than silently discarding their change.
///
/// There is no create-if-absent counterpart. Nacos compares the digest only when
/// it is non-blank, so it cannot express "must not exist"; emulating that needs a
/// read followed by a CAS and is not atomic.
pub async fn ConfigClient::publish_config_cas(
  self : ConfigClient,
  key : @types.ConfigKey,
  content : String,
  expected_md5 : String,
) -> Bool raise @types.NacosError {
  self.inner.publish_config(key, content, expected_md5)
}

///|
/// Delete a config. Deleting an absent config succeeds, so this is idempotent.
pub async fn ConfigClient::remove_config(
  self : ConfigClient,
  key : @types.ConfigKey,
) -> Bool raise @types.NacosError {
  self.inner.remove_config(key)
}

///|
/// Start watching a config.
///
/// The returned keys already differ from what the client holds — on a first
/// subscribe that is the key itself, and it is how the caller gets an initial
/// value. **Read every returned key.** A subscriber that ignores this list will
/// not see anything until the config changes.
///
/// Listening is server-side state tied to this connection: it ends when the
/// connection does.
pub async fn ConfigClient::subscribe(
  self : ConfigClient,
  key : @types.ConfigKey,
) -> Array[@types.ConfigKey] raise @types.NacosError {
  self.inner.subscribe(key)
}

///|
/// Stop watching a config.
pub async fn ConfigClient::unsubscribe(
  self : ConfigClient,
  key : @types.ConfigKey,
) -> Bool raise @types.NacosError {
  self.inner.unsubscribe(key)
}

///|
/// The next config change, or `None` when nothing arrives within `timeout_ms`.
///
/// The notification carries only the key, never the new content: read the config
/// again before using it. Only one caller may be waiting here at a time — they
/// would share the single push stream and each would take half the events.
pub async fn ConfigClient::next_change(
  self : ConfigClient,
  timeout_ms : Int32,
) -> @types.ConfigKey? raise @types.NacosError {
  self.inner.next_change(timeout_ms)
}

///|
/// Re-register every subscription after a reconnect.
///
/// Returns the keys that changed while the client was disconnected — the only
/// changes it can have missed, and therefore the ones it must re-read.
pub async fn ConfigClient::resubscribe_all(
  self : ConfigClient,
) -> Array[@types.ConfigKey] raise @types.NacosError {
  self.inner.resubscribe_all()
}

///|
/// How many configs are currently watched.
pub fn ConfigClient::subscription_count(self : ConfigClient) -> Int32 {
  self.inner.subscription_count()
}

///|
/// How many values the offline snapshot is holding.
pub fn ConfigClient::snapshot_size(self : ConfigClient) -> Int32 {
  self.inner.snapshot_size()
}
