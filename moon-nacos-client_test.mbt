// Blackbox tests: these exercise the package exactly as an outside user would.
//
// The point is not coverage — the network paths need a real server — but that
// the public surface is usable without reaching into `internal/`. If a type
// stops being re-exported or a factory loses its default, this fails to compile.

///|
test "ConfigKey defaults match the Nacos defaults" {
  let key = @moon-nacos-client.ConfigKey::new("application.yaml")
  assert_eq(key.data_id, "application.yaml")
  // Not our invention: Nacos puts every config in DEFAULT_GROUP unless told
  // otherwise, and a client that defaulted to "" would silently address a
  // different config than the console shows.
  assert_eq(key.group, "DEFAULT_GROUP")
  assert_eq(key.tenant, "")
}

///|
test "ConfigKey builders are chainable and do not mutate the original" {
  let base = @moon-nacos-client.ConfigKey::new("app.yaml")
  let scoped = base.with_group("PROD").with_tenant("ns-1")
  assert_eq(scoped.group, "PROD")
  assert_eq(scoped.tenant, "ns-1")
  assert_eq(base.group, "DEFAULT_GROUP")
  assert_eq(base.tenant, "")
}

///|
test "ConfigKey prints as group/dataId and compares by all three parts" {
  let key = @moon-nacos-client.ConfigKey::new("app.yaml")
  assert_eq(key.to_string(), "DEFAULT_GROUP/app.yaml")
  assert_true(key.equals(@moon-nacos-client.ConfigKey::new("app.yaml")))
  assert_false(key.equals(key.with_tenant("ns-1")))
}

///|
test "ConfigValue exposes content, md5 and content type" {
  let value : @moon-nacos-client.ConfigValue = {
    content: "server.port=8080",
    md5: "0cc175b9",
    content_type: "text",
  }
  assert_eq(value.content, "server.port=8080")
  assert_eq(value.md5, "0cc175b9")
  assert_eq(value.content_type, "text")
}

///|
test "NacosError is re-exported with its retry classification" {
  let err : @moon-nacos-client.NacosError = @moon-nacos-client.NacosError::Closed
  assert_true(err.is_retryable())
  assert_false(@moon-nacos-client.NacosError::Auth("nope").is_retryable())
}
