// Whitebox tests for the listen registry.
//
// The network half of subscribing needs a server; what is pinned here is the
// bookkeeping, because a registry that double-registers or forgets an md5 turns
// into duplicate callbacks or a permanent "everything changed" loop.

///|
fn key_a() -> @types.ConfigKey {
  @types.ConfigKey::new("a.yaml")
}

///|
test "register records the key and its md5" {
  let registry = ConfigListenRegistry::new()
  let _ = registry.register(key_a(), "m1")
  assert_eq(registry.size(), 1)
  assert_true(registry.contains(key_a()))
  assert_eq(registry.md5_of(key_a()), "m1")
}

///|
test "registering twice does not double up" {
  // Two registrations for one key would make the server send two notifies for a
  // single change, and the caller's callback would run twice.
  let registry = ConfigListenRegistry::new()
  let first = registry.register(key_a(), "m1")
  let second = registry.register(key_a(), "m2")
  assert_eq(registry.size(), 1)
  // The existing subscription wins: its md5 is what the server currently knows.
  assert_eq(registry.md5_of(key_a()), "m1")
  assert_eq(first.last_md5.val, second.last_md5.val)
}

///|
test "unregister reports whether the key was watched" {
  let registry = ConfigListenRegistry::new()
  let _ = registry.register(key_a(), "")
  assert_true(registry.unregister(key_a()))
  assert_false(registry.unregister(key_a()))
  assert_eq(registry.size(), 0)
}

///|
test "unregister leaves other keys alone" {
  let registry = ConfigListenRegistry::new()
  let _ = registry.register(key_a(), "m1")
  let _ = registry.register(key_a().with_group("G2"), "m2")
  let _ = registry.unregister(key_a())
  assert_false(registry.contains(key_a()))
  assert_true(registry.contains(key_a().with_group("G2")))
}

///|
test "set_md5 updates a watched key and ignores an unwatched one" {
  let registry = ConfigListenRegistry::new()
  let _ = registry.register(key_a(), "")
  registry.set_md5(key_a(), "fresh")
  assert_eq(registry.md5_of(key_a()), "fresh")
  // Recording an md5 for something we never subscribed must not create an entry.
  registry.set_md5(@types.ConfigKey::new("other.yaml"), "x")
  assert_eq(registry.size(), 1)
}

///|
test "md5_of an unwatched key is empty, not an error" {
  let registry = ConfigListenRegistry::new()
  assert_eq(registry.md5_of(key_a()), "")
}

///|
test "items carries every subscription with its current md5" {
  let registry = ConfigListenRegistry::new()
  let _ = registry.register(key_a(), "m1")
  let _ = registry.register(
    @types.ConfigKey::new("b.yaml").with_tenant("ns"),
    "",
  )
  registry.set_md5(key_a(), "m2")
  let items = registry.items()
  assert_eq(items.length(), 2)
  assert_eq(items[0].key.data_id, "a.yaml")
  assert_eq(items[0].md5, "m2")
  assert_eq(items[1].key.tenant, "ns")
  assert_eq(items[1].md5, "")
}

///|
test "items of an empty registry is an empty list, not a crash" {
  assert_eq(ConfigListenRegistry::new().items().length(), 0)
}

///|
test "subscriptions are per tenant, so one dataId can be watched twice" {
  let registry = ConfigListenRegistry::new()
  let _ = registry.register(key_a(), "m1")
  let _ = registry.register(key_a().with_tenant("ns2"), "m2")
  assert_eq(registry.size(), 2)
  assert_eq(registry.md5_of(key_a()), "m1")
  assert_eq(registry.md5_of(key_a().with_tenant("ns2")), "m2")
}
