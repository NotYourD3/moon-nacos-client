///|
/// `true` when the expression raised. Keeps the negative-path tests reading as
/// one line instead of a `try`/`catch` block each.
fn[T] is_none(value : T?) -> Bool {
  value is None
}

///|
test "server address defaults to port 8848 when only a host is given" {
  let addr = @types.ServerAddr::parse("10.0.0.1")
  assert_eq(addr.host, "10.0.0.1")
  assert_eq(addr.port, 8848)
}

///|
test "server address keeps an explicit port" {
  let addr = @types.ServerAddr::parse("nacos.local:8850")
  assert_eq(addr.host, "nacos.local")
  assert_eq(addr.port, 8850)
}

///|
test "server address trims surrounding whitespace" {
  let addr = @types.ServerAddr::parse("  127.0.0.1:8848  ")
  assert_eq(addr.host, "127.0.0.1")
  assert_eq(addr.port, 8848)
}

///|
test "grpc port is the http port plus 1000" {
  assert_eq(@types.ServerAddr::parse("127.0.0.1:8848").grpc_port(), 9848)
  assert_eq(@types.ServerAddr::parse("nacos:8850").grpc_port(), 9850)
  assert_eq(@types.ServerAddr::parse("nacos").grpc_port(), 9848)
}

///|
test "server address rejects malformed input" {
  assert_true(is_none(Some(@types.ServerAddr::parse("")) catch { _ => None }))
  assert_true(
    is_none(Some(@types.ServerAddr::parse("   ")) catch { _ => None }),
  )
  assert_true(
    is_none(Some(@types.ServerAddr::parse("host:abc")) catch { _ => None }),
  )
  assert_true(
    is_none(Some(@types.ServerAddr::parse("host:0")) catch { _ => None }),
  )
  assert_true(
    is_none(Some(@types.ServerAddr::parse("host:65536")) catch { _ => None }),
  )
  assert_true(
    is_none(Some(@types.ServerAddr::parse(":8848")) catch { _ => None }),
  )
  // More than one colon is an IPv6 literal, which this form does not accept.
  assert_true(
    is_none(Some(@types.ServerAddr::parse("::1")) catch { _ => None }),
  )
}

///|
test "options start with the documented defaults" {
  let opts = @types.NacosOptions::new([@types.ServerAddr::parse("127.0.0.1")])
  assert_eq(opts.namespace_id, "")
  assert_eq(opts.request_timeout_ms, 3000)
  assert_eq(opts.connect_timeout_ms, 5000)
  assert_eq(opts.reconnect_initial_ms, 500)
  assert_eq(opts.reconnect_max_ms, 30000)
  match opts.auth {
    @types.NoAuth => ()
    @types.UsernamePassword(_, _) =>
      fail("auth should be disabled unless configured")
  }
}

///|
test "with_auth carries the credentials without mutating the original" {
  let base = @types.NacosOptions::new([@types.ServerAddr::parse("127.0.0.1")])
  let authed = base.with_auth("nacos", "secret")
  match authed.auth {
    @types.UsernamePassword(user, pass) => {
      assert_eq(user, "nacos")
      assert_eq(pass, "secret")
    }
    @types.NoAuth => fail("expected credentials")
  }
  match base.auth {
    @types.NoAuth => ()
    @types.UsernamePassword(_, _) =>
      fail("with_auth must not mutate the receiver")
  }
}

///|
test "with_* helpers keep the untouched fields" {
  let opts = @types.NacosOptions::new([@types.ServerAddr::parse("127.0.0.1")])
    .with_namespace("prod")
    .with_timeouts(request_timeout_ms=1000, connect_timeout_ms=2000)
    .with_reconnect(initial_ms=100, max_ms=5000)
  assert_eq(opts.namespace_id, "prod")
  assert_eq(opts.request_timeout_ms, 1000)
  assert_eq(opts.connect_timeout_ms, 2000)
  assert_eq(opts.reconnect_initial_ms, 100)
  assert_eq(opts.reconnect_max_ms, 5000)
  assert_eq(opts.servers.length(), 1)
}

///|
test "from_server_strings parses every entry" {
  let opts = @types.NacosOptions::from_server_strings([
    "10.0.0.1:8848", "10.0.0.2", "nacos:8850",
  ])
  assert_eq(opts.servers.length(), 3)
  assert_eq(opts.servers[1].port, 8848)
  assert_eq(opts.servers[2].grpc_port(), 9850)
}

///|
test "from_server_strings rejects an empty list" {
  assert_true(
    is_none(
      Some(@types.NacosOptions::from_server_strings([])) catch {
        _ => None
      },
    ),
  )
}

///|
test "from_server_strings fails on a malformed entry" {
  assert_true(
    is_none(
      Some(@types.NacosOptions::from_server_strings(["ok:8848", "bad:port"])) catch {
        _ => None
      },
    ),
  )
}
