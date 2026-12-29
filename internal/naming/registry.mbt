// What this client has told the server, so it can be told again.
//
// Two records, and they have different lifetimes on the server:
//
// - **Subscriptions** are dropped with the connection. Replaying them is
//   mandatory, or a subscriber goes silently deaf after a reconnect.
// - **Registrations** are ephemeral by default, which means the server removes
//   them the moment the link drops. Replaying them is mandatory — a service
//   that reconnects but forgets to re-register disappears from discovery while
//   happily answering requests.
// - **Persistent registrations** (`ephemeral = false`) are the exception: the
//   server keeps them in its persistent store across disconnects and restarts,
//   so they are recorded (for counts and deregistration bookkeeping) but never
//   replayed. The Java client's redo service likewise only caches ephemeral
//   instances. Replaying one would resurrect an instance an operator removed
//   while this client was offline and overwrite server-side changes with our
//   stale copy.

///|
/// A service being watched, plus the cluster filter the subscription used.
///
/// `clusters` is remembered because the server applies it when deciding *what*
/// to push: re-subscribing with the wrong filter after a reconnect would deliver
/// the wrong instance set with no error to notice it by.
pub(all) struct ServiceSubscription {
  key : @types.ServiceKey
  clusters : String
}

///|
/// An instance this client registered, kept so it can be registered again.
pub(all) struct InstanceRegistration {
  key : @types.ServiceKey
  instance : @types.Instance
}

///|
/// The set of services watched and instances registered through one client.
///
/// Linear arrays again: subscriptions are counted in tens, and a composite
/// string key has to stay unambiguous when a service name contains the
/// separator.
pub struct NamingRegistry {
  subscriptions : Array[ServiceSubscription]
  registrations : Array[InstanceRegistration]
}

///|
pub fn NamingRegistry::new() -> NamingRegistry {
  { subscriptions: [], registrations: [], }
}

///|
/// Watch a service, or return the existing subscription when it is already
/// watched.
///
/// Idempotent for the same reason the config registry is: a second registration
/// would make the server push every change twice, and the caller would run its
/// handler twice for one change.
pub fn NamingRegistry::subscribe(
  self : NamingRegistry,
  key : @types.ServiceKey,
  clusters : String,
) -> ServiceSubscription {
  for index, entry in self.subscriptions {
    if entry.key.equals(key) {
      // Re-subscribing with a different cluster filter replaces the remembered
      // one: replay and unsubscribe must use the filter the server last saw.
      self.subscriptions[index] = { key, clusters, }
      return self.subscriptions[index]
    }
  }
  let subscription : ServiceSubscription = { key, clusters, }
  self.subscriptions.push(subscription)
  subscription
}

///|
fn NamingRegistry::find_subscription(
  self : NamingRegistry,
  key : @types.ServiceKey,
) -> ServiceSubscription? {
  for entry in self.subscriptions {
    if entry.key.equals(key) {
      return Some(entry)
    }
  }
  None
}

///|
pub fn NamingRegistry::unsubscribe(
  self : NamingRegistry,
  key : @types.ServiceKey,
) -> Bool {
  for index, entry in self.subscriptions {
    if entry.key.equals(key) {
      let _ = self.subscriptions.remove(index)
      return true
    }
  }
  false
}

///|
pub fn NamingRegistry::is_subscribed(
  self : NamingRegistry,
  key : @types.ServiceKey,
) -> Bool {
  self.find_subscription(key) is Some(_)
}

///|
pub fn NamingRegistry::subscriptions(
  self : NamingRegistry,
) -> Array[ServiceSubscription] {
  self.subscriptions.copy()
}

///|
/// The cluster filter a subscription was registered with; `""` when it is not
/// watched. Needed by `unsubscribe`, which must remove exactly the subscription
/// the server holds.
pub fn NamingRegistry::clusters_of(
  self : NamingRegistry,
  key : @types.ServiceKey,
) -> String {
  match self.find_subscription(key) {
    Some(entry) => entry.clusters
    None => ""
  }
}

///|
/// Record an instance this client registered.
///
/// Matching is on endpoint (`ip:port`), not on the whole instance: re-registering
/// the same address with a new weight is an update, and keeping two records for
/// it would re-register both after a reconnect — the second overwriting the first
/// with stale fields.
pub fn NamingRegistry::add_registration(
  self : NamingRegistry,
  key : @types.ServiceKey,
  instance : @types.Instance,
) -> Unit {
  for index, entry in self.registrations {
    if entry.key.equals(key) && entry.instance.same_endpoint(instance) {
      self.registrations[index] = { key, instance, }
      return
    }
  }
  self.registrations.push({ key, instance, })
}

///|
pub fn NamingRegistry::remove_registration(
  self : NamingRegistry,
  key : @types.ServiceKey,
  instance : @types.Instance,
) -> Bool {
  for index, entry in self.registrations {
    if entry.key.equals(key) && entry.instance.same_endpoint(instance) {
      let _ = self.registrations.remove(index)
      return true
    }
  }
  false
}

///|
/// Every recorded registration, ephemeral and persistent alike, in registration
/// order. Used for bookkeeping; replay uses `replayable_registrations`.
pub fn NamingRegistry::registrations(
  self : NamingRegistry,
) -> Array[InstanceRegistration] {
  self.registrations.copy()
}

///|
/// The registrations that must be sent to a fresh connection: the ephemeral
/// ones the server dropped when the previous connection died.
///
/// Persistent instances are filtered out on purpose — they live in the server's
/// persistent store and survive the disconnect; see the file comment above.
pub fn NamingRegistry::replayable_registrations(
  self : NamingRegistry,
) -> Array[InstanceRegistration] {
  let out : Array[InstanceRegistration] = []
  for entry in self.registrations {
    if entry.instance.ephemeral {
      out.push(entry)
    }
  }
  out
}

///|
pub fn NamingRegistry::subscription_count(self : NamingRegistry) -> Int32 {
  self.subscriptions.length()
}

///|
pub fn NamingRegistry::registration_count(self : NamingRegistry) -> Int32 {
  self.registrations.length()
}
