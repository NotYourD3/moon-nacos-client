///|
/// Exponential reconnect backoff.
///
/// A Nacos client that loses its connection must come back, but a server that is
/// down would be hammered by every client reconnecting on a fixed interval. The
/// delay therefore grows by `factor` per attempt up to `max_ms`, and callers are
/// expected to spread the herd with `jittered_delay_ms` rather than reconnecting
/// on the exact same millisecond.
pub(all) struct BackoffPolicy {
  initial_ms : Int32
  max_ms : Int32
  factor : Double
}

///|
/// Defaults: 0.5s, 30s, doubling. These match `NacosOptions::new`, so a caller
/// that never touches the policy still behaves the same as the transport does.
pub fn BackoffPolicy::new(
  initial_ms~ : Int32 = 500,
  max_ms~ : Int32 = 30000,
  factor~ : Double = 2.0,
) -> BackoffPolicy {
  { initial_ms, max_ms, factor, }
}

///|
/// The deterministic delay before attempt number `attempt` (0-based): the first
/// retry waits `initial_ms`, the next `initial_ms * factor`, and so on, clamped
/// at `max_ms`.
///
/// A negative attempt is treated as the first one, and a policy whose
/// `initial_ms` already exceeds `max_ms` is clamped on the first call — either
/// way the result is always within `[initial_ms, max_ms]` up to the cap.
pub fn BackoffPolicy::delay_ms(self : BackoffPolicy, attempt : Int32) -> Int32 {
  let cap = self.max_ms.to_double()
  let start = if self.initial_ms.to_double() > cap {
    cap
  } else {
    self.initial_ms.to_double()
  }
  let mut delay = start
  let mut round = 0
  while round < attempt && delay < cap {
    delay = delay * self.factor
    round = round + 1
  }
  let bounded = if delay > cap { cap } else { delay }
  bounded.to_int()
}

///|
/// The same delay, spread over ±20% so that a fleet of clients that dropped
/// together does not reconnect in lockstep.
///
/// `roll` is a value in `[0, 1)`; anything outside is clamped. Pass a fixed value
/// in tests to keep the assertion exact.
pub fn BackoffPolicy::jittered_delay_ms(
  self : BackoffPolicy,
  attempt : Int32,
  roll : Double,
) -> Int32 {
  let clamped = if roll < 0.0 { 0.0 } else if roll > 1.0 { 1.0 } else { roll }
  let base = self.delay_ms(attempt).to_double()
  let spread = 0.8 + 0.4 * clamped
  (base * spread).to_int()
}
