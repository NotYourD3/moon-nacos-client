// Callback-style listeners.
//
// `subscribe` + `next_change` is a pull loop: the caller owns the iteration and
// decides when to look at a change. That is the right shape for a MoonBit
// program that already has a main loop, and the wrong shape for a service that
// just wants a function called when its config moves. This file keeps the
// registry for the second style; the push stream is fanned out in
// `dispatch.mbt`.
//
// One callback per key, deliberately. Nacos' Java client allows several
// listeners on one key, but a second callback on the same key is almost always
// a bug (two places reacting to one config), and silently replacing is the
// behaviour that makes "register the handler" idempotent across restarts.
// `add` says so in its documentation; a test pins it.

///|
/// Called with the key and the value as it stands *after* the change.
///
/// The push carries no content, so the dispatcher re-reads the config before
/// calling. `None` means the key was deleted (or has never existed while the
/// listener was installed); there is no separate delete event, matching the
/// server's own "a notify is a notify" model.
pub type ConfigListener = (@types.ConfigKey, @types.ConfigValue?) -> Unit

///|
pub(all) struct ConfigCallbackEntry {
  key : @types.ConfigKey
  listener : ConfigListener
}

///|
/// The set of keys that have a callback attached.
pub struct ConfigCallbackRegistry {
  entries : Array[ConfigCallbackEntry]
}

///|
pub fn ConfigCallbackRegistry::new() -> ConfigCallbackRegistry {
  { entries: [], }
}

///|
/// Attach (or replace) the callback for a key. Returns `true` when an earlier
/// callback was replaced.
pub fn ConfigCallbackRegistry::add(
  self : ConfigCallbackRegistry,
  key : @types.ConfigKey,
  listener : ConfigListener,
) -> Bool {
  for index, entry in self.entries {
    if entry.key.equals(key) {
      self.entries[index] = { key, listener, }
      return true
    }
  }
  self.entries.push({ key, listener, })
  false
}

///|
/// Drop the callback for a key. Returns whether one was there.
pub fn ConfigCallbackRegistry::remove(
  self : ConfigCallbackRegistry,
  key : @types.ConfigKey,
) -> Bool {
  for index, entry in self.entries {
    if entry.key.equals(key) {
      let _ = self.entries.remove(index)
      return true
    }
  }
  false
}

///|
/// The callback attached to a key, if any.
pub fn ConfigCallbackRegistry::find(
  self : ConfigCallbackRegistry,
  key : @types.ConfigKey,
) -> ConfigListener? {
  for entry in self.entries {
    if entry.key.equals(key) {
      return Some(entry.listener)
    }
  }
  None
}

///|
pub fn ConfigCallbackRegistry::contains(
  self : ConfigCallbackRegistry,
  key : @types.ConfigKey,
) -> Bool {
  self.find(key) is Some(_)
}

///|
pub fn ConfigCallbackRegistry::size(self : ConfigCallbackRegistry) -> Int32 {
  self.entries.length()
}
