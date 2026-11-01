// The queue that carries md5-detected changes across a reconnect.
//
// Every case here corresponds to a way the recovery can go wrong: a change
// reported twice (subscriber callback fires twice for one edit), a change
// reported out of order, or a change lost because the queue was cleared by a
// second reconnect.

///|
fn key(n : Int32) -> @types.ConfigKey {
  @types.ConfigKey::new("app-" + n.to_string() + ".yaml")
}

///|
test "a change found after a reconnect is handed out once" {
  let pending = PendingChanges::new()
  pending.push(key(1))
  assert_eq(pending.size(), 1)
  let first = pending.pop()
  assert_true(first is Some(k) && k.data_id == "app-1.yaml")
  assert_eq(pending.size(), 0)
  assert_true(pending.pop() is None)
}

///|
test "the same key queued twice is reported once" {
  // md5 comparison is per batch, and a batch can be sent more than once during
  // a flappy reconnect. Reporting the key twice would fire a subscriber
  // callback twice for what was a single edit.
  let pending = PendingChanges::new()
  pending.push(key(1))
  pending.push(key(1))
  assert_eq(pending.size(), 1)
}

///|
test "changes come back in the order the server listed them" {
  let pending = PendingChanges::new()
  pending.push(key(1))
  pending.push(key(2))
  pending.push(key(3))
  let mut seen = ""
  while pending.pop() is Some(k) {
    seen += k.data_id + ";"
  }
  assert_eq(seen, "app-1.yaml;app-2.yaml;app-3.yaml;")
}

///|
test "keys are distinct when only the tenant differs" {
  // Same dataId and group in two namespaces are two different configs; a queue
  // keyed on dataId alone would swallow one of them.
  let pending = PendingChanges::new()
  pending.push(key(1))
  pending.push(key(1).with_tenant("ns-2"))
  assert_eq(pending.size(), 2)
}

///|
test "an empty queue reports nothing rather than a placeholder" {
  let pending = PendingChanges::new()
  assert_eq(pending.size(), 0)
  assert_true(pending.pop() is None)
}
