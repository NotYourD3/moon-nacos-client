// Whitebox tests for the login module. The network call is covered by the
// end-to-end smoke test; everything that can be wrong on the wire is tested
// here, offline.

///|
test "form body percent-encodes credentials" {
  // A real Nacos password can contain any of these; unencoded, the form parser
  // would split the password at `&` and silently authenticate with garbage.
  assert_eq(
    login_form_body("nacos", "p@ss+word&x=1"),
    "username=nacos&password=p%40ss%2Bword%26x%3D1",
  )
}

///|
test "form body leaves unreserved characters alone" {
  assert_eq(
    login_form_body("dev-user_1", "abc.123~ok"),
    "username=dev-user_1&password=abc.123~ok",
  )
}

///|
test "login response yields token and ttl" {
  let result = parse_login_response(
    "{\"accessToken\":\"eyJhbGciOi.x.y\",\"tokenTtl\":18000,\"globalAdmin\":true,\"username\":\"nacos\"}",
  )
  assert_eq(result.access_token, "eyJhbGciOi.x.y")
  assert_eq(result.token_ttl_seconds, 18000L)
  assert_true(result.global_admin)
}

///|
test "login response without token is an auth failure" {
  let result : @types.NacosError? = try {
    let _ = parse_login_response("{\"username\":\"nacos\"}")
    None
  } catch {
    err => Some(err)
  }
  match result {
    Some(err) =>
      if err is @types.NacosError::Auth(_) {
        ()
      } else {
        fail("expected an auth error")
      }
    None => fail("expected an auth error")
  }
}

///|
test "non-JSON login response is an auth failure, not a crash" {
  let result : @types.NacosError? = try {
    let _ = parse_login_response("<html>login page</html>")
    None
  } catch {
    err => Some(err)
  }
  match result {
    Some(err) =>
      if err is @types.NacosError::Auth(_) {
        ()
      } else {
        fail("expected an auth error")
      }
    None => fail("expected an auth error")
  }
}

///|
test "missing ttl and admin flag default to zero and false" {
  let result = parse_login_response("{\"accessToken\":\"t\"}")
  assert_eq(result.token_ttl_seconds, 0L)
  assert_false(result.global_admin)
}
