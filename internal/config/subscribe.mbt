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
  // A reconnect since the last call means the server forgot everything; put it
  // back before adding to the list, or the new key would be the only one the
  // server knows about.
  let restored = self.restore_listeners()
  let resolved = self.resolve(key)
  let known_md5 = match self.snapshot.get(resolved) {
    Some(value) => value.md5
    None => ""
  }
  // An already-watched key keeps the md5 it has been reporting; a new one
  // starts from the snapshot's digest (empty on a first subscribe).
  let md5 = if self.listeners.contains(resolved) {
    self.listeners.md5_of(resolved)
  } else {
    known_md5
  }
  let items : Array[@protocol.ConfigListenItem] = [{ key: resolved, md5, }]
  let generation = self.connection.generation()
  let changed = self.send_listen(items, true)
  // Register only after the server acknowledged. Registering first would leave
  // a failed subscribe behind as a live subscription that starts firing later
  // on its own.
  if !self.listeners.contains(resolved) {
    let _ = self.listeners.register(resolved, known_md5)
  }
  // Claim the new generation only if the replay of older listeners succeeded
  // and the link did not change while this request was in flight. Otherwise
  // force the marker stale: a concurrent restore may already have moved it to
  // the new generation before this listener was registered locally, and
  // leaving it there would tell `is_synced()` that a listener it never sent is
  // live on the server.
  if restored && self.connection.generation() == generation {
    self.listened_generation.val = generation
  } else {
    self.listened_generation.val = -1
  }
  changed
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
  let generation = self.connection.generation()
  let _ = self.send_listen(items, false)
  let removed = self.listeners.unregister(resolved)
  if self.connection.generation() != generation {
    // Best effort on the replacement link: a concurrent replay may have
    // re-added this listener before it was removed locally. A leftover
    // server-side listener only costs ignored pushes, so a failure here is not
    // worth failing an unsubscribe that already succeeded.
    let _ = self.send_listen(items, false) catch { _ => [] }
  }
  removed
}

///|
/// Re-register every subscription in one round trip.
///
/// Called automatically before any operation that touches the listen state
/// (`subscribe`, `unsubscribe`, `next_change`), because a reconnect silently
/// empties the server's copy of this table. Exposed as well so a caller can
/// force the check at a moment of its own choosing.
///
/// Returns the keys that changed while we were away — those are the ones a
/// caller must re-read, and the only place a change can be missed entirely if
/// it is dropped. `next_change` reports them first, so a loop that keeps
/// reading changes does not need to look at this return value separately.
pub async fn ConfigService::resubscribe_all(
  self : ConfigService,
) -> Array[@types.ConfigKey] raise @types.NacosError {
  if self.listeners.size() == 0 {
    self.listened_generation.val = self.connection.generation()
    return []
  }
  let generation = self.connection.generation()
  let changed = self.send_listen(self.listeners.items(), true)
  // If the link changed while the listen was in flight, the registration landed
  // on a connection that is already gone. Leave the marker stale so it is sent
  // again, rather than falsely recording the new generation as covered.
  if self.connection.generation() == generation {
    self.listened_generation.val = generation
  }
  // Keep the changes reachable for `next_change` even if this call was made by
  // the restore path rather than by the caller.
  for key in changed {
    self.restored_changes.push(key)
  }
  changed
}

///|
/// Whether the server-side listen set is known to match the live connection.
pub fn ConfigService::is_synced(self : ConfigService) -> Bool {
  self.listened_generation.val == self.connection.generation()
}

///|
/// Re-register the listeners if the connection they belong to is gone.
///
/// The check is a generation comparison, so on the steady path this costs
/// nothing. A failure is swallowed rather than raised: this runs inside other
/// operations, and the caller should see the failure of the operation it
/// actually asked for — not a background repair it never requested. The
/// generation stays stale on failure, so the next call tries again.
///
/// Returns whether the listeners are known to be registered on the live
/// connection after this call.
pub async fn ConfigService::restore_listeners(
  self : ConfigService,
) -> Bool noraise {
  let generation = self.connection.generation()
  if generation == self.listened_generation.val {
    return true
  }
  if self.listeners.size() == 0 {
    self.listened_generation.val = generation
    return true
  }
  // Failure — and cancellation — leave the generation stale, so the next call
  // simply tries again. Re-registering is idempotent on the server, so a
  // half-finished attempt is not a state anyone has to clean up.
  let outcome : Result[Array[@types.ConfigKey], @types.NacosError] = Ok(
    self.resubscribe_all(),
  ) catch {
    err => Err(err)
  }
  match outcome {
    Ok(_) => self.is_synced()
    Err(_) => false
  }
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
/// Only one reader may call this at a time: they draw from a single queue, and
/// two readers would take a notification each and neither would see both.
///
/// Changes that happened while the client was disconnected are reported first.
/// They are not pushes and never will be — the server only pushes to connections
/// that were listening at the time — so the client recovers them by comparing
/// md5s when it re-registers, and the dispatcher hands them to the same queue
/// this function reads from.
pub async fn ConfigService::next_change(
  self : ConfigService,
  timeout_ms : Int32,
) -> @types.ConfigKey? raise @types.NacosError {
  let _ = self.restore_listeners()
  match self.pushed_changes.pop() {
    Some(key) => Some(key)
    None => {
      // The dispatcher may be parked on the push queue; the signal queue is
      // what wakes this waiter the moment a key lands in `pushed_changes`.
      // A closed signal queue (`shutdown`) returns immediately as `None` here
      // and the closed check below turns it into `NacosError::Closed`.
      let _ = @async.with_timeout_opt(timeout_ms, () => {
        let _ = self.change_signal.get() catch { _ => () }
      }) catch {
        _ => None
      }
      match self.pushed_changes.pop() {
        Some(key) => Some(key)
        None =>
          if self.connection.is_closed() {
            raise @types.NacosError::Closed
          } else {
            None
          }
      }
    }
  }
}

///|
/// How many keys are currently watched.
pub fn ConfigService::subscription_count(self : ConfigService) -> Int32 {
  self.listeners.size()
}
