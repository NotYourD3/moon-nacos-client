// Whitebox tests for the callback registry.
//
// The network half (push -> re-read -> callback) is exercised by `cmd/listener`
// against a live server; what can be pinned here is the bookkeeping that
// decides *which* callback fires and how many times.

///|
fn callback_key(name : String) -> @types.ConfigKey {
  @types.ConfigKey::new(name)
}

///|
fn listener_value(content : String) -> @types.ConfigValue {
  { content, md5: "", content_type: "text", }
}

///|
fn recording_listener(seen : Ref[Array[(String, String)]]) -> ConfigListener {
  (key, value) => {
    match value {
      Some(config) => {
        let entry : (String, String) = (key.data_id, config.content)
        seen.val.push(entry)
      }
      None => {
        let entry : (String, String) = (key.data_id, "<deleted>")
        seen.val.push(entry)
      }
    }
  }
}

///|
test "add stores a callback and find returns it" {
  let registry = ConfigCallbackRegistry::new()
  let seen : Ref[Array[(String, String)]] = Ref([])
  assert_false(registry.add(callback_key("a.yaml"), recording_listener(seen)))
  assert_true(registry.contains(callback_key("a.yaml")))
  assert_eq(registry.size(), 1)
  match registry.find(callback_key("a.yaml")) {
    Some(listener) =>
      listener(callback_key("a.yaml"), Some(listener_value("v1")))
    None => fail("the callback should be findable")
  }
  assert_eq(seen.val.length(), 1)
}

///|
test "adding a second callback replaces the first" {
  // One key, one callback: registering twice must not fire twice per change.
  let registry = ConfigCallbackRegistry::new()
  let first : Ref[Array[(String, String)]] = Ref([])
  let second : Ref[Array[(String, String)]] = Ref([])
  assert_false(registry.add(callback_key("a.yaml"), recording_listener(first)))
  assert_true(registry.add(callback_key("a.yaml"), recording_listener(second)))
  assert_eq(registry.size(), 1)
  match registry.find(callback_key("a.yaml")) {
    Some(listener) =>
      listener(callback_key("a.yaml"), Some(listener_value("v2")))
    None => fail("the replacement callback should be findable")
  }
  assert_eq(first.val.length(), 0)
  assert_eq(second.val.length(), 1)
}

///|
test "remove drops only the matching key and reports whether it was there" {
  let registry = ConfigCallbackRegistry::new()
  let seen : Ref[Array[(String, String)]] = Ref([])
  let _ = registry.add(callback_key("a.yaml"), recording_listener(seen))
  let _ = registry.add(callback_key("b.yaml"), recording_listener(seen))
  assert_true(registry.remove(callback_key("a.yaml")))
  assert_false(registry.remove(callback_key("a.yaml")))
  assert_false(registry.contains(callback_key("a.yaml")))
  assert_true(registry.contains(callback_key("b.yaml")))
  assert_eq(registry.size(), 1)
}

///|
test "keys with different tenants are different entries" {
  // The same dataId in two namespaces is two configs, hence two listeners.
  let registry = ConfigCallbackRegistry::new()
  let seen : Ref[Array[(String, String)]] = Ref([])
  let plain = @types.ConfigKey::new("a.yaml")
  let other = @types.ConfigKey::new("a.yaml").with_tenant("ns-2")
  let _ = registry.add(plain, recording_listener(seen))
  assert_false(registry.add(other, recording_listener(seen)))
  assert_eq(registry.size(), 2)
  assert_true(registry.remove(plain))
  assert_true(registry.contains(other))
}
