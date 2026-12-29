// Changes discovered by comparing md5s after a reconnect.
//
// A disconnect does not merely delay push notifications — it *loses* them. The
// server pushes to connections that were listening at the time, and for the
// duration of an outage this client was not one of them. The only way back is
// the md5 comparison that `ConfigBatchListenRequest` performs, whose reply lists
// every key whose server-side digest differs from ours.
//
// Those keys are not pushes, so they cannot arrive through `next_push`. They are
// queued here and drained by the dispatcher, which moves them into the normal
// delivery path: visible to `next_change` and firing callbacks, in order.

///|
/// A queue of keys that changed while the client was disconnected.
pub(all) struct PendingChanges {
  items : Ref[Array[@types.ConfigKey]]
}

///|
pub fn PendingChanges::new() -> PendingChanges {
  { items: Ref([]), }
}

///|
/// Queue a key, ignoring one that is already queued.
///
/// De-duplication is the point: a config edited five times during an outage
/// still needs one re-read, and reporting it five times would fire a subscriber
/// callback five times for a single final value.
pub fn PendingChanges::push(
  self : PendingChanges,
  key : @types.ConfigKey,
) -> Unit {
  let items = self.items.val
  for existing in items {
    if existing.equals(key) {
      return
    }
  }
  items.push(key)
}

///|
/// Take the oldest queued key.
pub fn PendingChanges::pop(self : PendingChanges) -> @types.ConfigKey? {
  let items = self.items.val
  if items.length() == 0 {
    return None
  }
  // `remove` mutates in place, and `items` and the field reference the same
  // array — no reassignment needed.
  Some(items.remove(0))
}

///|
pub fn PendingChanges::size(self : PendingChanges) -> Int32 {
  self.items.val.length()
}
