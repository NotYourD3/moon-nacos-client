// Choosing an instance to call.
//
// Pure functions over a list the server gave us: no clock, no state, no
// connection. That is deliberate — "which instance do I call" is the part of
// discovery a caller will actually unit-test, and it should not need a server to
// test.
//
// The filter comes first and is not negotiable:
//
//   healthy   — the server says the instance is passing its checks
//   enabled   — an operator did not take it out of rotation
//   weight>0  — the instance has said it wants no traffic
//
// Ignoring any one of those turns a graceful drain or a failing node into errors
// the caller cannot see coming.

///|
/// The instances that may take traffic, in the order the server gave them.
pub fn selectable(instances : Array[@types.Instance]) -> Array[@types.Instance] {
  let out : Array[@types.Instance] = []
  for instance in instances {
    if instance.is_selectable() {
      out.push(instance)
    }
  }
  out
}

///|
/// Pick one instance by weight.
///
/// `roll` is a value in `[0, 1)` supplied by the caller rather than drawn here:
/// a test can then pin the choice, and the caller decides how much randomness it
/// wants (a shared PRNG, a per-process one, or none for a single-instance
/// service).
///
/// Returns `None` when nothing is selectable — an empty service, or one where
/// every instance is unhealthy, disabled or weighted zero. That is a normal
/// state during a rollout, so it is `None` rather than an error.
pub fn weighted_pick(
  candidates : Array[@types.Instance],
  roll : Double,
) -> @types.Instance? {
  let mut total = 0.0
  for instance in candidates {
    if instance.is_selectable() {
      total += instance.weight
    }
  }
  if total <= 0.0 {
    return None
  }
  let clamped = if roll < 0.0 {
    0.0
  } else if roll >= 1.0 {
    // `roll` is specified as [0, 1); accepting 1.0 by clamping keeps a caller's
    // off-by-one from producing `None` on a non-empty candidate set.
    0.999999
  } else {
    roll
  }
  let target = clamped * total
  let mut accumulated = 0.0
  for instance in candidates {
    if instance.is_selectable() {
      accumulated += instance.weight
      if target < accumulated {
        return Some(instance)
      }
    }
  }
  // Only reachable through floating-point drift at the very end of the range.
  for index = candidates.length() - 1; index >= 0; index = index - 1 {
    if candidates[index].is_selectable() {
      return Some(candidates[index])
    }
  }
  None
}
