///|
test "request ids start at 1 and increase" {
  let gen = RequestIdGen::new()
  assert_eq(gen.issued(), 0L)
  assert_eq(gen.next(), 1L)
  assert_eq(gen.next(), 2L)
  assert_eq(gen.issued(), 2L)
}

///|
test "copies of a generator share the same counter" {
  // The counter lives in a `Ref`, so handing the generator to another layer must
  // not fork it: two ids handed out from the same client may never collide.
  let a = RequestIdGen::new()
  let b = a
  assert_eq(a.next(), 1L)
  assert_eq(b.next(), 2L)
  assert_eq(a.issued(), 2L)
}

///|
test "backoff doubles from the initial delay" {
  let policy = BackoffPolicy::new(initial_ms=100, max_ms=10000, factor=2.0)
  assert_eq(policy.delay_ms(0), 100)
  assert_eq(policy.delay_ms(1), 200)
  assert_eq(policy.delay_ms(2), 400)
  assert_eq(policy.delay_ms(3), 800)
}

///|
test "backoff never exceeds the cap" {
  let policy = BackoffPolicy::new(initial_ms=100, max_ms=1000, factor=2.0)
  assert_eq(policy.delay_ms(4), 1000)
  assert_eq(policy.delay_ms(64), 1000)
}

///|
test "a negative attempt is treated as the first one" {
  let policy = BackoffPolicy::new(initial_ms=100, max_ms=1000, factor=2.0)
  assert_eq(policy.delay_ms(-5), 100)
}

///|
test "an initial delay above the cap is clamped immediately" {
  let policy = BackoffPolicy::new(initial_ms=5000, max_ms=1000, factor=2.0)
  assert_eq(policy.delay_ms(0), 1000)
}

///|
test "jitter spreads the delay over plus or minus twenty percent" {
  let policy = BackoffPolicy::new(initial_ms=1000, max_ms=10000, factor=2.0)
  assert_eq(policy.jittered_delay_ms(0, 0.0), 800)
  assert_eq(policy.jittered_delay_ms(0, 0.5), 1000)
  assert_eq(policy.jittered_delay_ms(0, 1.0), 1200)
}

///|
test "jitter clamps rolls outside the unit interval" {
  let policy = BackoffPolicy::new(initial_ms=1000, max_ms=10000, factor=2.0)
  assert_eq(policy.jittered_delay_ms(0, 2.0), 1200)
  assert_eq(policy.jittered_delay_ms(0, -1.0), 800)
}

///|
test "default policy matches the documented reconnect curve" {
  let policy = BackoffPolicy::new()
  assert_eq(policy.initial_ms, 500)
  assert_eq(policy.max_ms, 30000)
  assert_eq(policy.factor, 2.0)
  assert_eq(policy.delay_ms(0), 500)
  assert_eq(policy.delay_ms(6), 30000)
}
