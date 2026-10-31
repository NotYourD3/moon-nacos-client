///|
test "transport, timeout and closed are retryable" {
  assert_true(@types.NacosError::Transport("connection reset").is_retryable())
  assert_true(@types.NacosError::Timeout("deadline exceeded").is_retryable())
  assert_true(@types.NacosError::Closed.is_retryable())
}

///|
test "auth, not-found, server and protocol errors are not retryable" {
  assert_false(@types.NacosError::Auth("bad credentials").is_retryable())
  assert_false(@types.NacosError::NotFound("dataId missing").is_retryable())
  assert_false(@types.NacosError::Server(500, "boom").is_retryable())
  assert_false(@types.NacosError::Protocol("truncated payload").is_retryable())
}

///|
test "errors render a readable message" {
  assert_eq(
    @types.NacosError::Server(403, "no permission").to_string(),
    "server(403): no permission",
  )
  assert_eq(@types.NacosError::Closed.to_string(), "client closed")
}
