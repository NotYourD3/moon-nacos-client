// Faning the config push stream out to callbacks and to `next_change`.
//
// Before this file there was exactly one reader of `connection.next_push`, and
// it was the caller of `next_change`. Callbacks need a reader of their own, and
// two readers must not race for the same push: a push consumed by the
// dispatcher is one the pull loop will never see. So the dispatcher becomes the
// single reader and every notification is recorded twice — once in the pull
// queue and once as a callback call. `next_change` reads from that queue instead
// of from the socket.
//
// The task is started by `NacosClient::connect` for every client, not only for
// clients that register a callback. That keeps the two styles on the same path:
// there is no mode switch, no "you turned callbacks on so `next_change` stopped
// working", and the recovery replay (which fills `restored_changes`) has a
// consumer even on a client that never loops on `next_change`.

///|
/// How long the dispatcher parks on the push queue when idle. It also bounds how
/// late a change discovered by the reconnect replay is delivered.
const DISPATCH_WAIT_MS : Int32 = 100

///|
/// Attach a callback to a config key and start watching it.
///
/// If the key already has a callback, the new one replaces it — registering the
/// same handler twice does not make it fire twice. The subscription is
/// idempotent on the server for the same reason.
///
/// The current value is delivered once, synchronously, when it exists: a
/// service that starts after its config was written should not have to wait for
/// the next edit to learn the value. Later changes are delivered from the
/// dispatcher task when the server pushes them; the dispatcher re-reads the
/// config before calling, because the push carries only the key.
///
/// A callback runs on the dispatcher's task and must not block it for long or
/// call back into the client (the call would wait for a re-read that is itself
/// waiting for the callback to return). Hand work off to your own task instead.
pub async fn ConfigService::add_listener(
  self : ConfigService,
  key : @types.ConfigKey,
  listener : ConfigListener,
) -> Unit raise @types.NacosError {
  let resolved = self.resolve(key)
  let previous = self.callbacks.find(resolved)
  let had_subscription = self.listeners.contains(resolved)
  let _ = self.callbacks.add(resolved, listener)
  let subscribed : Result[Array[@types.ConfigKey], @types.NacosError] = Ok(
    self.subscribe(resolved),
  ) catch {
    err => Err(err)
  }
  match subscribed {
    Err(err) => {
      // The caller was told the listener was not installed. Put the registry
      // back the way it was rather than leaving a callback that fires later.
      self.restore_callback(resolved, previous)
      raise err
    }
    Ok(_) => ()
  }
  let current : Result[@types.ConfigValue?, @types.NacosError] = Ok(
    self.get_config(resolved),
  ) catch {
    err => Err(err)
  }
  match current {
    Ok(Some(value)) => listener(resolved, Some(value))
    Ok(None) => ()
    Err(err) => {
      // The initial read failed, so the listener is not ready. Roll the whole
      // installation back: restore the previous callback (or drop the new one)
      // and drop a subscription that was added only for this listener.
      self.restore_callback(resolved, previous)
      if !had_subscription {
        let _ = self.unsubscribe(resolved) catch { _ => false }
      }
      raise err
    }
  }
}

///|
/// Put a callback registry entry back after a failed `add_listener`.
fn ConfigService::restore_callback(
  self : ConfigService,
  key : @types.ConfigKey,
  previous : ConfigListener?,
) -> Unit {
  match previous {
    Some(listener) => {
      let _ = self.callbacks.add(key, listener)
    }
    None => {
      let _ = self.callbacks.remove(key)
    }
  }
}

///|
/// Detach the callback for a key and stop watching it.
///
/// Returns `false` when the key had no callback. The server-side unsubscribe
/// happens before the callback is dropped, so a failed call leaves the two
/// sides agreeing that the listener is still installed and a retry is safe.
pub async fn ConfigService::remove_listener(
  self : ConfigService,
  key : @types.ConfigKey,
) -> Bool raise @types.NacosError {
  let resolved = self.resolve(key)
  if !self.callbacks.contains(resolved) {
    return false
  }
  let _ = self.unsubscribe(resolved)
  ignore(self.callbacks.remove(resolved))
  true
}

///|
/// How many configs currently have a callback attached.
pub fn ConfigService::listener_count(self : ConfigService) -> Int32 {
  self.callbacks.size()
}

///|
/// Wake a `next_change` waiter, if one is parked on the signal queue.
///
/// The queue holds one item, so a second change before the waiter runs is a
/// no-op: the waiter drains every pending key once it wakes, and one wake-up is
/// enough for any number of keys.
fn ConfigService::wake_change(self : ConfigService) -> Unit {
  let _ = self.change_signal.try_put(()) catch { _ => false }
}

///|
/// Record one changed key: visible to `next_change`, and — when a callback is
/// attached — delivered to that callback with the freshly-read value.
async fn ConfigService::deliver(
  self : ConfigService,
  key : @types.ConfigKey,
) -> Unit noraise {
  self.pushed_changes.push(key)
  self.wake_change()
  self.deliver_callback(key)
}

///|
/// Re-read a changed key and hand the value to its callback.
///
/// A failed re-read is queued for retry rather than reported as a deletion:
/// "could not ask" and "it is gone" are different facts, and a callback told
/// `None` because the link blinked would tear down its config for no reason.
async fn ConfigService::deliver_callback(
  self : ConfigService,
  key : @types.ConfigKey,
) -> Unit noraise {
  match self.callbacks.find(key) {
    None => ()
    Some(listener) => {
      let fetched : Result[@types.ConfigValue?, @types.NacosError] = Ok(
        self.get_config(key),
      ) catch {
        err => Err(err)
      }
      match fetched {
        Ok(value) => listener(key, value)
        Err(_) => self.callback_retry.push(key)
      }
    }
  }
}

///|
/// The dispatcher is the only caller of this: keeping restored changes moving
/// here means callbacks always run on the dispatcher's task, never on whichever
/// task happened to call `next_change`.
async fn ConfigService::pump_restored(self : ConfigService) -> Unit noraise {
  while true {
    match self.restored_changes.pop() {
      Some(key) =>
        // A key may have been unsubscribed between the listen request and its
        // reply; do not report a change for something no longer watched.
        if self.listeners.contains(key) {
          self.deliver(key)
        }
      None => break
    }
  }
}

///|
/// Retry callback deliveries whose re-read failed last time. Each key is tried
/// once per dispatcher turn: a key that fails again goes back on the list and
/// waits for the next turn instead of spinning inside this loop.
async fn ConfigService::pump_retry(self : ConfigService) -> Unit noraise {
  let pending : Array[@types.ConfigKey] = []
  while true {
    match self.callback_retry.pop() {
      Some(key) => pending.push(key)
      None => break
    }
  }
  for key in pending {
    self.deliver_callback(key)
  }
}

///|
/// The single consumer of the config push stream.
///
/// Runs for the life of the client and exits when the push queue is closed by a
/// teardown (the connection's close closes it), so it never outlives the group
/// that spawned it.
pub async fn ConfigService::run_dispatcher(self : ConfigService) -> Unit {
  while !self.connection.is_closed() {
    self.pump_restored()
    self.pump_retry()
    let pushed : @protocol.Payload? = self.connection.next_push(
      DISPATCH_WAIT_MS,
    ) catch {
      _ => break
    }
    match pushed {
      Some(payload) =>
        if @protocol.is_config_change_notify(payload.type_name()) {
          match @protocol.parse_config_change_notify(payload.json_text()) {
            Some(pushed_key) => {
              // Resolve through the connection namespace before matching: a
              // push for a namespaced config may omit `tenant`, and comparing
              // the raw key with a namespaced subscription would drop it.
              let key = self.resolve(pushed_key)
              // A push for a key this client never subscribed to is harmless:
              // it can happen when two clients share a connection.
              if self.listeners.contains(key) {
                self.deliver(key)
              }
            }
            None => ()
          }
        }
      None => ()
    }
  }
}

///|
/// Release the wake-up queue so a `next_change` caller blocked in it returns
/// immediately after `close` instead of waiting out its timeout.
pub fn ConfigService::shutdown(self : ConfigService) -> Unit {
  self.change_signal.close()
}
