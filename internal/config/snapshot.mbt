// The in-memory snapshot: the last value the *server* confirmed for a key.
//
// Scope is deliberately narrow. The snapshot exists so a caller that has read a
// config once can still serve it during an outage; it is not a cache that
// speeds up reads, and it never holds a value we wrote but did not read back.
// Persisting it to disk is a stretch goal — see `docs/DESIGN.md` §13.

///|
/// One remembered config.
pub(all) struct SnapshotEntry {
  key : @types.ConfigKey
  value : @types.ConfigValue
}

///|
/// Last-known-good values, keyed by the full `dataId`/`group`/`tenant` triple.
///
/// A linear scan rather than a hash map: a service holds tens of configs, not
/// millions, and comparing three strings is cheaper than building a composite
/// key that still has to be unambiguous when a dataId contains the separator.
pub struct ConfigSnapshot {
  entries : Array[SnapshotEntry]
}

///|
pub fn ConfigSnapshot::new() -> ConfigSnapshot {
  { entries: [], }
}

///|
pub fn ConfigSnapshot::get(
  self : ConfigSnapshot,
  key : @types.ConfigKey,
) -> @types.ConfigValue? {
  for entry in self.entries {
    if entry.key.equals(key) {
      return Some(entry.value)
    }
  }
  None
}

///|
/// Remember a value, replacing any previous one for the same key.
pub fn ConfigSnapshot::put(
  self : ConfigSnapshot,
  key : @types.ConfigKey,
  value : @types.ConfigValue,
) -> Unit {
  for index, entry in self.entries {
    if entry.key.equals(key) {
      self.entries[index] = { key, value, }
      return
    }
  }
  self.entries.push({ key, value, })
}

///|
/// Forget a key.
///
/// Called after a successful write or delete. The snapshot is a record of what
/// the server said, and a local write makes that record a guess — the md5 is
/// unknown until the next read confirms it — so the honest move is to drop the
/// entry rather than to keep a value we can no longer vouch for.
pub fn ConfigSnapshot::remove(
  self : ConfigSnapshot,
  key : @types.ConfigKey,
) -> Unit {
  for index, entry in self.entries {
    if entry.key.equals(key) {
      let _ = self.entries.remove(index)
      return
    }
  }
}

///|
pub fn ConfigSnapshot::size(self : ConfigSnapshot) -> Int32 {
  self.entries.length()
}
