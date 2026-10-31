// Reads and writes against the config centre.
//
// Three decisions shape this file, and each of them is a place where a
// plausible-looking alternative is wrong in a way tests would not catch:
//
// 1. **`300` is absent, not failure.** `get_config` returns `None` for an
//    unwritten key. Raising `NotFound` here would make a normal first run look
//    like a broken deployment.
// 2. **The snapshot only stands in for a *network* failure.** If the server
//    answers "not there", the config is not there — reading a stale copy back
//    would resurrect a config someone deliberately deleted.
// 3. **A write invalidates the snapshot instead of updating it.** The publish
//    reply carries no md5, so after a write we hold a value we cannot vouch
//    for. Dropping the entry costs one extra fetch and keeps the md5 honest,
//    which matters because the listen protocol is md5-based.

///|
/// The config-centre operations bound to one live connection.
///
/// Holds no task of its own: pushes are read by whoever owns the connection
/// (see `internal/config/listen.mbt`), so a service can be created and dropped
/// without leaving a task behind.
pub struct ConfigService {
  connection : @transport.Connection
  /// Applied to keys whose `tenant` is empty. Comes from the connection, so a
  /// caller that configured its namespace once does not have to repeat it on
  /// every key.
  namespace_id : String
  request_timeout_ms : Int32
  snapshot : ConfigSnapshot
  /// Keys being watched. Lives here rather than beside the connection so a read
  /// can keep the recorded md5 in step with what the server just told us — see
  /// `ConfigListenRegistry::set_md5`.
  listeners : ConfigListenRegistry
}

///|
pub fn ConfigService::new(
  connection : @transport.Connection,
  namespace_id : String,
  request_timeout_ms : Int32,
) -> ConfigService {
  {
    connection,
    namespace_id,
    request_timeout_ms,
    snapshot: ConfigSnapshot::new(),
    listeners: ConfigListenRegistry::new(),
  }
}

///|
/// What a read actually produced. The three cases exist because they are
/// *different facts*: a fresh value can be trusted, an absent config means "use
/// your defaults", and a stale one means "the network is down, this is what the
/// server last told me".
pub(all) enum ConfigRead {
  Fresh(@types.ConfigValue)
  Absent
  Stale(@types.ConfigValue)
}

///|
/// Fall back to the connection's namespace when the key does not name one.
fn resolve_key(
  key : @types.ConfigKey,
  namespace_id : String,
) -> @types.ConfigKey {
  if key.tenant == "" && namespace_id != "" {
    key.with_tenant(namespace_id)
  } else {
    key
  }
}

///|
fn ConfigService::resolve(
  self : ConfigService,
  key : @types.ConfigKey,
) -> @types.ConfigKey {
  resolve_key(key, self.namespace_id)
}

///|
/// The read decision, extracted from `get_config` so it can be exercised without
/// a socket. `fetched` is `Err(message)` only for a transport failure — every
/// other error propagates before we reach here.
///
/// The rule that matters: a *network* failure may fall back to the snapshot,
/// but the server saying "absent" must not. Falling back on `Absent` would
/// resurrect a config that was deleted on purpose, which is the one failure mode
/// a config centre must never have.
fn decide_read(
  fetched : Result[@types.ConfigValue?, String],
  cached : @types.ConfigValue?,
) -> ConfigRead raise @types.NacosError {
  match fetched {
    Ok(Some(value)) => Fresh(value)
    Ok(None) => Absent
    Err(message) =>
      match cached {
        Some(value) => Stale(value)
        None => raise @types.NacosError::Transport(message)
      }
  }
}

///|
/// Fetch a config.
///
/// - `Some(value)` — the server has it (or, on a network failure, the last value
///   it confirmed).
/// - `None` — the server answered and the config does not exist.
///
/// A transport failure with nothing in the snapshot raises `Transport` rather
/// than returning `None`: "I could not ask" and "it is not there" are different
/// facts, and a caller that treats them the same will happily boot with an
/// empty config.
pub async fn ConfigService::get_config(
  self : ConfigService,
  key : @types.ConfigKey,
) -> @types.ConfigValue? raise @types.NacosError {
  let resolved = self.resolve(key)
  let body = @protocol.config_query_body(
    @transport.next_request_id(),
    resolved,
    "",
    "",
  )
  let fetched : Result[@types.ConfigValue?, String] = try {
    let payload = self.connection.request_payload(
      "ConfigQueryRequest",
      body,
      self.request_timeout_ms,
    )
    let text = payload.json_text()
    let meta = @protocol.parse_response_meta(text)
    Ok(@protocol.parse_config_query_response(meta, text))
  } catch {
    @types.NacosError::Transport(message) => Err(message)
    // `Closed`, `Server` and `Protocol` are not network weather. Retrying them
    // against a snapshot would hide a real fault, so they propagate.
    err => raise err
  }
  match decide_read(fetched, self.snapshot.get(resolved)) {
    Fresh(value) => {
      // Keep the listen registry's md5 in step with what the server just said.
      // Skipping this does not lose changes, but it does make the next listen
      // re-report every subscribed key as changed.
      self.listeners.set_md5(resolved, value.md5)
      self.snapshot.put(resolved, value)
      Some(value)
    }
    Absent => None
    Stale(value) => Some(value)
  }
}

///|
/// Publish a config. Returns `true` when the server accepted the write.
///
/// `cas_md5` is check-and-set, and the empty string is meaningful: `Some("")`
/// means *create only, do not overwrite* — the write fails if the config already
/// exists. `None` is an unconditional overwrite. Pass the md5 from a previous
/// `get_config` for a compare-and-set update.
pub async fn ConfigService::publish_config(
  self : ConfigService,
  key : @types.ConfigKey,
  content : String,
  cas_md5 : String?,
) -> Bool raise @types.NacosError {
  let resolved = self.resolve(key)
  let body = @protocol.config_publish_body(
    @transport.next_request_id(),
    resolved,
    content,
    cas_md5,
  )
  let meta = self.connection.request(
    "ConfigPublishRequest",
    body,
    self.request_timeout_ms,
  )
  match meta.to_error() {
    Some(err) => raise err
    None => ()
  }
  self.snapshot.remove(resolved)
  true
}

///|
/// Create a config only if it does not exist yet.
///
/// Sugar over `publish_config(key, content, Some(""))`; named because "publish
/// that must not clobber" is a different intent from "publish" and reads badly
/// as a trailing empty string at the call site.
pub async fn ConfigService::create_config(
  self : ConfigService,
  key : @types.ConfigKey,
  content : String,
) -> Bool raise @types.NacosError {
  self.publish_config(key, content, Some(""))
}

///|
/// Delete a config.
///
/// Deleting an absent config is a success on the server, so this returns `true`
/// either way — the operation is idempotent by design and callers do not need
/// to check first.
pub async fn ConfigService::remove_config(
  self : ConfigService,
  key : @types.ConfigKey,
) -> Bool raise @types.NacosError {
  let resolved = self.resolve(key)
  let body = @protocol.config_remove_body(
    @transport.next_request_id(),
    resolved,
    "",
  )
  let meta = self.connection.request(
    "ConfigRemoveRequest",
    body,
    self.request_timeout_ms,
  )
  match meta.to_error() {
    Some(err) => raise err
    None => ()
  }
  self.snapshot.remove(resolved)
  true
}

///|
/// How many configs the snapshot is holding. Diagnostics and tests only.
pub fn ConfigService::snapshot_size(self : ConfigService) -> Int32 {
  self.snapshot.size()
}

///|
/// Look at the snapshot without touching the network.
pub fn ConfigService::snapshot_get(
  self : ConfigService,
  key : @types.ConfigKey,
) -> @types.ConfigValue? {
  self.snapshot.get(self.resolve(key))
}
