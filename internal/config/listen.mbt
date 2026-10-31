// Subscriptions and the change events they produce.
//
// Nacos 2.x config listening is md5-based and has two halves:
//
//   1. **Register** — a `ConfigBatchListenRequest` says "watch these keys, and
//      here is the md5 I currently hold". The reply lists the keys whose server
//      md5 differs, which is how a *fresh* subscribe discovers it is behind.
//   2. **Notify** — later changes arrive as unsolicited `ConfigChangeNotifyRequest`
//      pushes carrying only the key, never the content.
//
// Two consequences worth stating, because both surprise people:
//
// - A notify has no content, so a subscriber must re-read. A callback that
//   assumes the push carries the new value will act on stale data.
// - Registration is **additive** and per-connection. It is not a predicate the
//   server evaluates; it is state the server holds for us until the connection
//   dies. A reconnect therefore loses every subscription and they must be
//   re-registered — see `resubscribe_all`.

///|
/// One watched key plus the md5 the client last saw for it.
///
/// The md5 is what makes listening cheap: the server compares it with its own
/// and stays silent when they match. Keeping it stale (e.g. forgetting to update
/// it after a read) does not lose events — it only makes the server re-report
/// changes the client already knows about.
pub(all) struct ConfigSubscription {
  key : @types.ConfigKey
  last_md5 : Ref[String]
}

///|
/// The set of keys this client is watching.
///
/// A linear array again: subscriptions are counted in tens, and the alternative
/// (a composite string key) has to stay unambiguous when a dataId contains the
/// separator, which is more failure modes than a scan is worth avoiding.
pub struct ConfigListenRegistry {
  entries : Array[ConfigSubscription]
}

///|
pub fn ConfigListenRegistry::new() -> ConfigListenRegistry {
  { entries: [], }
}

///|
/// Watch a key, or return the existing subscription when it is already watched.
///
/// Idempotent on purpose: re-subscribing must not create a second registration,
/// because the server would then send two notifies for one change and the caller
/// would run its callback twice.
pub fn ConfigListenRegistry::register(
  self : ConfigListenRegistry,
  key : @types.ConfigKey,
  md5 : String,
) -> ConfigSubscription {
  match self.find(key) {
    Some(existing) => existing
    None => {
      let subscription : ConfigSubscription = { key, last_md5: Ref(md5), }
      self.entries.push(subscription)
      subscription
    }
  }
}

///|
fn ConfigListenRegistry::find(
  self : ConfigListenRegistry,
  key : @types.ConfigKey,
) -> ConfigSubscription? {
  for entry in self.entries {
    if entry.key.equals(key) {
      return Some(entry)
    }
  }
  None
}

///|
/// Drop a subscription. Returns whether it was there.
pub fn ConfigListenRegistry::unregister(
  self : ConfigListenRegistry,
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
pub fn ConfigListenRegistry::contains(
  self : ConfigListenRegistry,
  key : @types.ConfigKey,
) -> Bool {
  self.find(key) is Some(_)
}

///|
/// The md5 currently recorded for a key; `""` when it is not subscribed.
pub fn ConfigListenRegistry::md5_of(
  self : ConfigListenRegistry,
  key : @types.ConfigKey,
) -> String {
  match self.find(key) {
    Some(entry) => entry.last_md5.val
    None => ""
  }
}

///|
/// Record the md5 of a value the server just confirmed.
///
/// Called after every successful read. Without it the registry drifts stale and
/// the next listen re-reports every key as changed.
pub fn ConfigListenRegistry::set_md5(
  self : ConfigListenRegistry,
  key : @types.ConfigKey,
  md5 : String,
) -> Unit {
  match self.find(key) {
    Some(entry) => entry.last_md5.val = md5
    None => ()
  }
}

///|
/// The registry as the list a `ConfigBatchListenRequest` wants.
pub fn ConfigListenRegistry::items(
  self : ConfigListenRegistry,
) -> Array[@protocol.ConfigListenItem] {
  let items : Array[@protocol.ConfigListenItem] = []
  for entry in self.entries {
    items.push({ key: entry.key, md5: entry.last_md5.val, })
  }
  items
}

///|
pub fn ConfigListenRegistry::size(self : ConfigListenRegistry) -> Int32 {
  self.entries.length()
}
