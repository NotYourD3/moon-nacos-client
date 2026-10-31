// Subscribing to changes, and reading them off the push stream.
//
// The split from `service.mbt` is deliberate: reads are request/response and
// can be made on any connection at any time, while listening is *stateful on
// the server* — the server remembers who listens to what for as long as this
// connection lives, and forgets it the moment the socket closes.

///|
/// Watch a config.
///
/// Returns the keys the server says are already different from what we hold —
/// in practice the key just subscribed, because the md5 we send is whatever the
/// snapshot has (empty for a first subscribe). The caller is expected to read
/// each of them: this is how a subscriber gets its *initial* value, and skipping
/// it means the callback never fires until something changes.
///
/// Subscribing twice is harmless and does not double-register.
pub async fn ConfigService::subscribe(
  self : ConfigService,
  key : @types.ConfigKey,
) -> Array[@types.ConfigKey] raise @types.NacosError {
  let resolved = self.resolve(key)
  let known_md5 = match self.snapshot.get(resolved) {
    Some(value) => value.md5
    None => ""
  }
  let _ = self.listeners.register(resolved, known_md5)
  let items : Array[@protocol.ConfigListenItem] = [
    { key: resolved, md5: self.listeners.md5_of(resolved), },
  ]
  self.send_listen(items, true)
}

///|
/// Stop watching a config.
///
/// The registry entry is dropped only after the server acknowledged, so a failed
/// unsubscribe leaves the two sides agreeing: we still think we are listening,
/// and the server still does.
pub async fn ConfigService::unsubscribe(
  self : ConfigService,
  key : @types.ConfigKey,
) -> Bool raise @types.NacosError {
  let resolved = self.resolve(key)
  if !self.listeners.contains(resolved) {
    return true
  }
  let items : Array[@protocol.ConfigListenItem] = [
    { key: resolved, md5: self.listeners.md5_of(resolved), },
  ]
  let _ = self.send_listen(items, false)
  self.listeners.unregister(resolved)
}

///|
/// Re-register every subscription in one round trip.
///
/// Needed after a reconnect: registrations live on the connection, and a new
/// connection starts with none. Returns the keys that changed while we were
/// away — those are the ones a caller must re-read, and the only place a change
/// can be missed entirely if it is dropped.
pub async fn ConfigService::resubscribe_all(
  self : ConfigService,
) -> Array[@types.ConfigKey] raise @types.NacosError {
  if self.listeners.size() == 0 {
    return []
  }
  self.send_listen(self.listeners.items(), true)
}

///|
/// Send one `ConfigBatchListenRequest` and return the keys it reports as
/// changed. For `listen = false` the reply is meaningless, so it is discarded.
async fn ConfigService::send_listen(
  self : ConfigService,
  items : Array[@protocol.ConfigListenItem],
  listen : Bool,
) -> Array[@types.ConfigKey] raise @types.NacosError {
  let body = @protocol.config_batch_listen_body(
    @transport.next_request_id(),
    listen,
    items,
  )
  // The reply body matters here — `changedConfigs` is the whole answer — so this
  // is the payload-returning call, not `request`.
  let payload = self.connection.request_payload(
    "ConfigBatchListenRequest",
    body,
    self.request_timeout_ms,
  )
  let text = payload.json_text()
  let meta = @protocol.parse_response_meta(text)
  match meta.to_error() {
    Some(err) => raise err
    None => ()
  }
  if listen {
    @protocol.parse_changed_configs(text)
  } else {
    []
  }
}

///|
/// The next change notification, or `None` when nothing arrives in time.
///
/// Three things are deliberately folded into `None`: the timeout, a push that is
/// not a config notification (naming pushes arrive on the same stream), and a
/// notification for a key we are not watching. All three mean "nothing for you
/// to do", and a caller loops on this.
///
/// **The push carries no content** — only the key. Re-read the config after
/// acting on it; treating the notification itself as the new value is the
/// classic way to run on stale data.
///
/// Only one reader may call this at a time: they all share one stream, and two
/// readers would take a notification each and neither would see both.
pub async fn ConfigService::next_change(
  self : ConfigService,
  timeout_ms : Int32,
) -> @types.ConfigKey? raise @types.NacosError {
  let pushed = self.connection.next_push(timeout_ms)
  match pushed {
    None => None
    Some(payload) =>
      if !@protocol.is_config_change_notify(payload.type_name()) {
        None
      } else {
        match @protocol.parse_config_change_notify(payload.json_text()) {
          // Guard against a push for a key this client never subscribed to —
          // possible if two clients share a connection, and harmless to drop.
          Some(key) =>
            if self.listeners.contains(key) {
              Some(key)
            } else {
              None
            }
          None => None
        }
      }
  }
}

///|
/// How many keys are currently watched.
pub fn ConfigService::subscription_count(self : ConfigService) -> Int32 {
  self.listeners.size()
}
