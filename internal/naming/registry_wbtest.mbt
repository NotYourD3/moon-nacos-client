// Whitebox tests for the replay registry.
//
// This is the state that decides whether a reconnected client still looks
// registered and still receives pushes, so the rules worth pinning are the ones
// about identity: what counts as "already subscribed", and what counts as "the
// same registration".

///|
fn service(name : String) -> @types.ServiceKey {
  @types.ServiceKey::new(name)
}

///|
fn instance(ip : String, port : Int32) -> @types.Instance {
  @types.Instance::new(ip, port)
}

///|
test "subscribing twice keeps one entry" {
  let registry = NamingRegistry::new()
  let key = service("order-service")
  let first = registry.subscribe(key, "")
  let second = registry.subscribe(key, "")
  // A second server-side registration would make every change arrive twice and
  // run the caller's handler twice for one event.
  assert_eq(registry.subscription_count(), 1)
  assert_eq(first.key.to_string(), second.key.to_string())
}

///|
test "the cluster filter is remembered per subscription" {
  let registry = NamingRegistry::new()
  let key = service("order-service")
  let _ = registry.subscribe(key, "zone-a,zone-b")
  // Needed by `unsubscribe`: removing a subscription with the wrong filter
  // would leave the server pushing to a client that no longer wants it.
  assert_eq(registry.clusters_of(key), "zone-a,zone-b")
  assert_eq(registry.clusters_of(service("other")), "")
}

///|
test "unsubscribe drops exactly one subscription" {
  let registry = NamingRegistry::new()
  let key = service("order-service")
  let _ = registry.subscribe(key, "")
  let _ = registry.subscribe(service("user-service"), "")
  assert_true(registry.unsubscribe(key))
  assert_eq(registry.subscription_count(), 1)
  assert_false(registry.is_subscribed(key))
  assert_false(registry.unsubscribe(key))
}

///|
test "a second registration of the same endpoint updates the first" {
  let registry = NamingRegistry::new()
  let key = service("order-service")
  registry.add_registration(key, instance("10.0.0.7", 8080))
  registry.add_registration(key, instance("10.0.0.7", 8080).with_weight(5.0))
  // Identity is ip:port. Keeping both would replay two registrations after a
  // reconnect, the second overwriting the first with stale fields.
  assert_eq(registry.registration_count(), 1)
  assert_eq(registry.registrations()[0].instance.weight, 5.0)
}

///|
test "the same endpoint under another service is a separate registration" {
  let registry = NamingRegistry::new()
  registry.add_registration(
    service("order-service"),
    instance("10.0.0.7", 8080),
  )
  registry.add_registration(service("user-service"), instance("10.0.0.7", 8080))
  assert_eq(registry.registration_count(), 2)
}

///|
test "deregistering removes the record so it is not replayed" {
  let registry = NamingRegistry::new()
  let key = service("order-service")
  registry.add_registration(key, instance("10.0.0.7", 8080))
  assert_true(registry.remove_registration(key, instance("10.0.0.7", 8080)))
  assert_eq(registry.registration_count(), 0)
  assert_false(registry.remove_registration(key, instance("10.0.0.7", 8080)))
}

///|
test "removing a registration of a different port leaves the original" {
  let registry = NamingRegistry::new()
  let key = service("order-service")
  registry.add_registration(key, instance("10.0.0.7", 8080))
  assert_false(registry.remove_registration(key, instance("10.0.0.7", 8081)))
  assert_eq(registry.registration_count(), 1)
}

///|
test "persistent registrations are recorded but not replayed" {
  let registry = NamingRegistry::new()
  let key = service("order-service")
  let ephemeral = instance("10.0.0.7", 8080)
  let persistent = instance("10.0.0.8", 8080).with_ephemeral(false)
  registry.add_registration(key, ephemeral)
  registry.add_registration(key, persistent)
  // Both are counted: the caller did register both.
  assert_eq(registry.registration_count(), 2)
  // Only the ephemeral one is sent again after a reconnect; the server never
  // dropped the persistent one, and replaying it would overwrite changes made
  // while this client was offline.
  let replayable = registry.replayable_registrations()
  assert_eq(replayable.length(), 1)
  assert_eq(replayable[0].instance.ip, "10.0.0.7")
}

///|
test "deregistering a persistent instance stops tracking it" {
  let registry = NamingRegistry::new()
  let key = service("order-service")
  let persistent = instance("10.0.0.8", 8080).with_ephemeral(false)
  registry.add_registration(key, persistent)
  assert_true(registry.remove_registration(key, persistent))
  assert_eq(registry.registration_count(), 0)
  assert_eq(registry.replayable_registrations().length(), 0)
}

///|
test "re-subscribing with a different cluster filter updates the remembered one" {
  let registry = NamingRegistry::new()
  let key = service("order-service")
  let _ = registry.subscribe(key, "zone-a")
  let _ = registry.subscribe(key, "zone-b")
  // Replay and unsubscribe must use the filter the server last acknowledged,
  // not the stale first one.
  assert_eq(registry.subscription_count(), 1)
  assert_eq(registry.clusters_of(key), "zone-b")
}
