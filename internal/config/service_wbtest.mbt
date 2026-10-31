// Whitebox tests for the config service's decisions.
//
// The network half of `ConfigService` is covered by the smoke binary against a
// real server; what is tested here is the part that decides *what a result
// means*, because those decisions are where a config client quietly goes wrong.

///|
fn config_value(content : String, md5 : String) -> @types.ConfigValue {
  { content, md5, content_type: "", }
}

///|
test "a fresh read is trusted and reported as fresh" {
  let outcome = decide_read(Ok(Some(config_value("a=1", "m1"))), None)
  match outcome {
    Fresh(value) => assert_eq(value.content, "a=1")
    _ => abort("expected Fresh")
  }
}

///|
test "a fresh read supersedes a stale snapshot" {
  let outcome = decide_read(
    Ok(Some(config_value("new", "m2"))),
    Some(config_value("old", "m1")),
  )
  match outcome {
    Fresh(value) => assert_eq(value.content, "new")
    _ => abort("expected Fresh")
  }
}

///|
test "absent stays absent even when a snapshot has a value" {
  // The server looked and said no. Handing back the cached copy would
  // resurrect a config that was deleted on purpose.
  let outcome = decide_read(Ok(None), Some(config_value("deleted", "m1")))
  match outcome {
    Absent => ()
    _ => abort("expected Absent")
  }
}

///|
test "a transport failure falls back to the snapshot as stale" {
  let outcome = decide_read(
    Err("connection reset"),
    Some(config_value("cached", "m1")),
  )
  match outcome {
    Stale(value) => assert_eq(value.content, "cached")
    _ => abort("expected Stale")
  }
}

///|
test "a transport failure with no snapshot raises instead of returning empty" {
  let raised = try {
    let _ = decide_read(Err("connection reset"), None)
    false
  } catch {
    @types.NacosError::Transport(message) =>
      message.contains("connection reset")
    _ => false
  }
  assert_true(raised)
}

///|
test "an empty key inherits the connection namespace" {
  let key = @types.ConfigKey::new("a.yaml")
  let resolved = resolve_key(key, "dev-ns")
  assert_eq(resolved.tenant, "dev-ns")
  assert_eq(resolved.data_id, "a.yaml")
  assert_eq(resolved.group, "DEFAULT_GROUP")
}

///|
test "a key that names its own tenant keeps it" {
  let key = @types.ConfigKey::new("a.yaml").with_tenant("prod-ns")
  assert_eq(resolve_key(key, "dev-ns").tenant, "prod-ns")
}

///|
test "no namespace on either side leaves the public namespace" {
  let key = @types.ConfigKey::new("a.yaml")
  assert_eq(resolve_key(key, "").tenant, "")
}

///|
test "snapshot put replaces rather than duplicates" {
  let snapshot = ConfigSnapshot::new()
  let key = @types.ConfigKey::new("a.yaml")
  snapshot.put(key, config_value("v1", "m1"))
  snapshot.put(key, config_value("v2", "m2"))
  assert_eq(snapshot.size(), 1)
  match snapshot.get(key) {
    Some(value) => assert_eq(value.content, "v2")
    None => abort("expected a value")
  }
}

///|
test "snapshot keys distinguish dataId, group and tenant" {
  let snapshot = ConfigSnapshot::new()
  let base = @types.ConfigKey::new("a.yaml")
  snapshot.put(base, config_value("base", "m1"))
  snapshot.put(base.with_group("G2"), config_value("group2", "m2"))
  snapshot.put(base.with_tenant("ns"), config_value("tenant", "m3"))
  assert_eq(snapshot.size(), 3)
  match snapshot.get(base.with_tenant("ns")) {
    Some(value) => assert_eq(value.content, "tenant")
    None => abort("expected the tenant-scoped value")
  }
}

///|
test "snapshot remove forgets exactly one key" {
  let snapshot = ConfigSnapshot::new()
  let key = @types.ConfigKey::new("a.yaml")
  snapshot.put(key, config_value("v1", "m1"))
  snapshot.put(key.with_group("G2"), config_value("v2", "m2"))
  snapshot.remove(key)
  assert_eq(snapshot.size(), 1)
  assert_true(snapshot.get(key) is None)
  assert_true(snapshot.get(key.with_group("G2")) is Some(_))
}

///|
test "removing an unknown key is a no-op" {
  let snapshot = ConfigSnapshot::new()
  snapshot.remove(@types.ConfigKey::new("nope"))
  assert_eq(snapshot.size(), 0)
}

///|
test "key equality covers all three parts" {
  let base = @types.ConfigKey::new("a.yaml")
  assert_true(base.equals(@types.ConfigKey::new("a.yaml")))
  assert_false(base.equals(base.with_group("G2")))
  assert_false(base.equals(base.with_tenant("ns")))
  assert_false(base.equals(@types.ConfigKey::new("b.yaml")))
}
