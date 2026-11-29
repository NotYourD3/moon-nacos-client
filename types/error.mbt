///|
/// The error every fallible operation in this SDK raises.
///
/// This is a `suberror` rather than a plain `enum` so that a call site can
/// narrow to the one variant it cares about (`Err(NotFound(_)) => fallback`)
/// while the compiler still forces handling of everything else it may raise.
pub(all) suberror NacosError {
  /// The connection could not be opened, or was lost mid-call.
  Transport(String)
  /// Login or token refresh was rejected by the server.
  Auth(String)
  /// The config or service asked for does not exist.
  NotFound(String)
  /// The server answered with a non-success business code.
  Server(Int32, String)
  /// The call exceeded its deadline.
  Timeout(String)
  /// The payload could not be decoded, or did not have the shape Nacos promises.
  Protocol(String)
  /// A local snapshot operation (write or read of the on-disk cache) failed.
  Snapshot(String)
  /// The client was closed before the call could run.
  Closed
}

///|
pub impl Show for NacosError with fn output(self, logger) {
  match self {
    Transport(message) => logger.write_string("transport: " + message)
    Auth(message) => logger.write_string("auth: " + message)
    NotFound(message) => logger.write_string("not found: " + message)
    Server(code, message) =>
      logger.write_string("server(" + code.to_string() + "): " + message)
    Timeout(message) => logger.write_string("timeout: " + message)
    Protocol(message) => logger.write_string("protocol: " + message)
    Snapshot(message) => logger.write_string("snapshot: " + message)
    Closed => logger.write_string("client closed")
  }
}

///|
pub extend NacosError with Show::{to_string, output}

///|
/// Whether the failure is worth retrying. A transport drop, a timeout and the
/// client having been closed are transient; an auth rejection or a malformed
/// payload is not, and retrying those only hides the real bug.
pub fn NacosError::is_retryable(self : NacosError) -> Bool {
  match self {
    Transport(_) | Timeout(_) | Closed => true
    Auth(_) | NotFound(_) | Server(_, _) | Protocol(_) | Snapshot(_) => false
  }
}
