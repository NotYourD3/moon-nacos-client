// Whitebox tests for instance selection.
//
// These are pure functions, but they encode the three conditions that decide
// whether a request goes to a node that explicitly said "not me". A passing
// health check is not permission to route: `enabled` and `weight` are separate
// decisions an operator and an instance make.

///|
fn endpoint(ip : String, port : Int32) -> @types.Instance {
  @types.Instance::new(ip, port)
}

///|
test "selection drops unhealthy, disabled and zero-weight instances" {
  let healthy = endpoint("10.0.0.1", 8080)
  let unhealthy = { ..healthy, healthy: false, }
  let disabled = { ..healthy, enabled: false, }
  let drained = healthy.with_weight(0.0)
  let kept = selectable([unhealthy, disabled, drained, healthy])
  assert_eq(kept.length(), 1)
  assert_eq(kept[0].to_string(), "10.0.0.1:8080")
}

///|
test "selection keeps server order" {
  let first = endpoint("10.0.0.1", 8080)
  let second = endpoint("10.0.0.2", 8080)
  let third = endpoint("10.0.0.3", 8080)
  let kept = selectable([third, first, second])
  assert_eq(kept[0].to_string(), "10.0.0.3:8080")
  assert_eq(kept[1].to_string(), "10.0.0.1:8080")
  assert_eq(kept[2].to_string(), "10.0.0.2:8080")
}

///|
test "weight splits the roll in proportion" {
  let light = endpoint("10.0.0.1", 8080).with_weight(1.0)
  let heavy = endpoint("10.0.0.2", 8080).with_weight(3.0)
  let candidates = [light, heavy]
  // Total weight 4: light owns [0, 0.25), heavy owns [0.25, 1).
  match weighted_pick(candidates, 0.1) {
    Some(picked) => assert_eq(picked.to_string(), "10.0.0.1:8080")
    None => fail("a selectable instance must be picked")
  }
  match weighted_pick(candidates, 0.5) {
    Some(picked) => assert_eq(picked.to_string(), "10.0.0.2:8080")
    None => fail("a selectable instance must be picked")
  }
}

///|
test "weighted_pick filters non-selectable candidates itself" {
  let bad = { ..endpoint("10.0.0.1", 8080), healthy: false, }
  let good = endpoint("10.0.0.2", 8080)
  match weighted_pick([bad, good], 0.99) {
    Some(picked) => assert_eq(picked.to_string(), "10.0.0.2:8080")
    None => fail("the healthy instance should win")
  }
}

///|
test "an out-of-range roll is clamped rather than returning nothing" {
  let only = endpoint("10.0.0.1", 8080)
  match weighted_pick([only], 1.0) {
    Some(picked) => assert_eq(picked.to_string(), "10.0.0.1:8080")
    None => fail("roll 1.0 should clamp to the last instance")
  }
  match weighted_pick([only], -3.0) {
    Some(picked) => assert_eq(picked.to_string(), "10.0.0.1:8080")
    None => fail("a negative roll should clamp to 0")
  }
}

///|
test "nothing selectable is None, not an error" {
  let drained = endpoint("10.0.0.1", 8080).with_weight(0.0)
  assert_true(weighted_pick([], 0.5) is None)
  assert_true(weighted_pick([drained], 0.5) is None)
  assert_eq(selectable([drained]).length(), 0)
}
