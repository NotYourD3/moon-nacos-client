// The parts of `Core` that can be exercised without a socket.
//
// Deliberately small. Most of what this file's parent does is I/O, and a test
// that mocks a gRPC channel would test the mock. What is left is the state
// machine around reconnection, and every case below is a bug that would
// otherwise only show up as "the client stopped working for no visible reason"
// on a cluster months later.

///|
fn options_with(servers : Array[@types.ServerAddr]) -> @types.NacosOptions {
  @types.NacosOptions::new(servers).with_reconnect(initial_ms=100, max_ms=800)
}

///|
fn addr(host : String) -> @types.ServerAddr {
  { host, port: 8848, }
}

///|
test "a new core starts disconnected and ungenerated" {
  let core = Core::new(options_with([addr("a")]))
  assert_true(core.link.val is None)
  assert_eq(core.generation.val, 0)
  assert_false(core.closed.val)
  // No task is running yet, so asking for a link must fail rather than hang.
  assert_true(core.tasks.val.is_empty())
}

///|
test "reconnecting walks the server list and wraps around" {
  // The point of the list is that a down node gets skipped. A client that kept
  // retrying the first address would make a three-node cluster behave like a
  // one-node cluster with two decorative entries.
  let core = Core::new(options_with([addr("a"), addr("b"), addr("c")]))
  assert_eq(core.current_addr().host, "a")
  assert_eq(core.next_addr().host, "b")
  assert_eq(core.next_addr().host, "c")
  assert_eq(core.next_addr().host, "a")
}

///|
test "a single-server client keeps retrying that server" {
  let core = Core::new(options_with([addr("only")]))
  assert_eq(core.next_addr().host, "only")
  assert_eq(core.next_addr().host, "only")
  assert_eq(core.addr_index.val, 0)
}

///|
test "reports from a link that was already replaced are ignored" {
  // Three tasks can notice the same drop — the pump, the heartbeat, a failed
  // request — and a late report from an abandoned link must not tear down the
  // one that replaced it.
  let core = Core::new(options_with([addr("a")]))
  core.generation.val = 4
  core.link.val = None
  core.mark_lost(3)
  // Nothing to assert about `link` (it was already None), but the call must not
  // have marked anything current: generation 4 is still the live one.
  assert_true(core.is_current(4))
  assert_false(core.is_current(3))
}

///|
test "a closed client ignores everything a task reports" {
  let core = Core::new(options_with([addr("a")]))
  core.closed.val = true
  // A closed core has no live generation, so a pump exiting during shutdown
  // cannot start a reconnect.
  assert_false(core.is_current(0))
  core.mark_lost(0)
}

///|
test "backoff is taken from the options, with a sanitiser" {
  let core = Core::new(options_with([addr("a")]))
  let policy = core.backoff()
  assert_eq(policy.initial_ms, 100)
  assert_eq(policy.max_ms, 800)
  assert_eq(policy.delay_ms(0), 100)
  assert_eq(policy.delay_ms(1), 200)
  assert_eq(policy.delay_ms(9), 800)
}

///|
test "a max below the initial does not produce a shrinking delay" {
  // A configuration mistake, not a supported setup — but the retry loop reads
  // this value, and a negative or decreasing delay would turn a reconnect storm
  // into a busy loop.
  let core = Core::new(
    @types.NacosOptions::new([addr("a")]).with_reconnect(
      initial_ms=500,
      max_ms=100,
    ),
  )
  let policy = core.backoff()
  assert_eq(policy.max_ms, 500)
  assert_eq(policy.delay_ms(0), 500)
  assert_eq(policy.delay_ms(5), 500)
}

///|
test "jitter stays inside the range the backoff expects" {
  for _ in 0..<200 {
    let roll = jitter_roll()
    assert_true(roll >= 0.0 && roll < 1.0)
  }
}
