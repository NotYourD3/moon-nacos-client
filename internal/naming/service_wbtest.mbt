// Whitebox tests for the empty-push disambiguation rule.
//
// A Nacos server can push an empty instance list right after a subscribe or
// between a deregistration and the next registration. The client re-checks the
// service to decide whether the emptiness is real. The rule is pure and worth
// pinning: mistaking "I could not ask" for "the service is gone" drops every
// live address.

///|
fn svc_instance(ip : String, port : Int32) -> @types.Instance {
  @types.Instance::new(ip, port)
}

///|
test "a non-empty re-check keeps the refreshed list and marks the push ignored" {
  let refreshed = [svc_instance("10.0.0.7", 8080)]
  let (instances, ignored) = resolve_empty_push(Some(refreshed), None)
  assert_true(ignored)
  assert_eq(instances.length(), 1)
  assert_eq(instances[0].ip, "10.0.0.7")
}

///|
test "a successful empty re-check confirms the service is empty" {
  let old = [svc_instance("10.0.0.7", 8080)]
  let (instances, ignored) = resolve_empty_push(Some([]), Some(old))
  assert_false(ignored)
  assert_eq(instances.length(), 0)
}

///|
test "a failed re-check falls back to the last known view" {
  let old = [svc_instance("10.0.0.7", 8080)]
  // Query failed. Reporting empty would tear down a service that is merely
  // unreachable from this client for a moment.
  let (instances, ignored) = resolve_empty_push(None, Some(old))
  assert_true(ignored)
  assert_eq(instances.length(), 1)
  assert_eq(instances[0].ip, "10.0.0.7")
}

///|
test "a failed re-check with no previous view reports empty" {
  let (instances, ignored) = resolve_empty_push(None, None)
  assert_false(ignored)
  assert_eq(instances.length(), 0)
}

///|
test "a failed re-check with an already empty view stays empty" {
  let (instances, ignored) = resolve_empty_push(None, Some([]))
  assert_false(ignored)
  assert_eq(instances.length(), 0)
}

///|
test "an empty naming namespace resolves to public" {
  assert_eq(resolve_namespace(""), "public")
  assert_eq(resolve_namespace("dev"), "dev")
}
