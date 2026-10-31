///|
/// Allocates the ids Nacos uses to match a reply to its request.
///
/// Nacos 2.x multiplexes every call over one gRPC connection and only needs the
/// id to be unique among in-flight calls. It must still never be reused after a
/// reconnect — a late push carrying an old id would otherwise be attributed to a
/// fresh request — so the counter lives on the client rather than on the socket,
/// and is never reset.
pub(all) struct RequestIdGen {
  counter : Ref[Int64]
}

///|
pub fn RequestIdGen::new() -> RequestIdGen {
  { counter: Ref(0L), }
}

///|
/// The next id, starting at 1. Nacos reserves 0 for "no request", so the first
/// value a caller sees is 1.
pub fn RequestIdGen::next(self : RequestIdGen) -> Int64 {
  let id = self.counter.val + 1L
  self.counter.val = id
  id
}

///|
/// How far the current value has advanced. Only useful for tests and metrics.
pub fn RequestIdGen::issued(self : RequestIdGen) -> Int64 {
  self.counter.val
}

///|
/// Process-wide generator used by the connection layer.
///
/// Nacos carries `requestId` as a **string** in the JSON body (not in the
/// envelope), and only needs it unique per connection. A monotonically
/// increasing number rendered as text satisfies that and, unlike the Java
/// client's UUIDs, stays readable in logs.
let shared_request_ids : RequestIdGen = RequestIdGen::new()

///|
pub fn next_request_id() -> String {
  shared_request_ids.next().to_string()
}
