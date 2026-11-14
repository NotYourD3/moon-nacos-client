// What this client has told the server, so it can be told again.
//
// Two records, and they have different lifetimes on the server:
//
// - **Subscriptions** are dropped with the connection. Replaying them is
//   mandatory, or a subscriber goes silently deaf after a reconnect.
// - **Registrations** are ephemeral by default, which means the server removes
//   them the moment the link drops. Replaying them is also mandatory — a service
//   that reconnects but forgets to re-register disappears from discovery while
//   happily answering requests.
//
// A persistent instance (`ephemeral = false`) survives on the server, and
// re-registering it is an idempotent overwrite rather than a duplicate. That is
// why one record covers both: the alternative is a second list whose only job is
// to be skipped, which is more state to keep consistent for no benefit.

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
  match self.find_subscription(key) {
    Some(existing) => existing
    None => {
      let subscription : ServiceSubscription = { key, clusters, }
      self.subscriptions.push(subscription)
      subscription
    }
  }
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
pub fn NamingRegistry::registrations(
  self : NamingRegistry,
) -> Array[InstanceRegistration] {
  self.registrations.copy()
}

///|
pub fn NamingRegistry::subscription_count(self : NamingRegistry) -> Int32 {
  self.subscriptions.length()
}

///|
pub fn NamingRegistry::registration_count(self : NamingRegistry) -> Int32 {
  self.registrations.length()
}
