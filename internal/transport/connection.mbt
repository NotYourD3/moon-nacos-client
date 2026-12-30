// The gRPC long connection: handshake, unary calls and the server-push stream.
//
// Getting the handshake order right is the whole ball game. The server rejects
// business requests on a connection it has not seen a `ConnectionSetupRequest`
// for (`ErrorResponse(UN_REGISTER)`), and that setup does **not** travel as a
// unary call — it goes out as the first message on the bi-directional stream.
// The sequence below mirrors `GrpcClient.connectToServer()` in the official Java
// client, verified against `alibaba/nacos`:
//
//   TCP → ServerCheckRequest (unary) → bi-stream → ConnectionSetupRequest
//
// `ServerCheckRequest` is the one unary call that works before registration,
// because the server handles it before its connection-validity check.
//
// A connection is not a one-shot object. The supervisor in `supervise.mbt`
// rebuilds it whenever the link drops, so everything below is written to be
// callable more than once against the same `Core`.

///|
/// The single unary method every Nacos request shares; the concrete operation is
/// named by `Payload.metadata.type`, not by the URL.
const REQUEST_PATH : String = "/Request/request"

///|
/// The bi-directional stream that carries setup and every server push.
const BIDI_PATH : String = "/BiRequestStream/requestBiStream"

///|
/// Reported in `ConnectionSetupRequest.clientVersion`; shows up in the server's
/// connection list, so it should identify this SDK rather than pretend to be the
/// Java client.
const CLIENT_VERSION : String = "moon-nacos-client/0.1.5"

///|
/// How long the legacy handshake waits for the server to register the
/// connection. The server registers synchronously inside its stream handler, but
/// the write only queues the bytes — the official client sleeps 100ms here for
/// the same reason instead of inventing a stronger guarantee.
const LEGACY_SETTLE_MS : Int32 = 100

///|
/// One Nacos client, holding a connection that repairs itself.
///
/// The handle is a set of shared references (`Core`), so copying it is free and
/// every copy sees reconnects. There is exactly one connection behind it, so
/// create one per process or per namespace, not per call.
struct Connection {
  core : Core
}

///|
/// Encode one request into a gRPC message body.
fn encode_request(
  type_name : String,
  body : String,
  headers : Map[String, String],
) -> Bytes {
  // `clientIp` is left empty rather than guessed. On the gRPC path the server
  // identifies a connection by `connectionId` (and, for naming, by the
  // `module=naming` setup label); the IP is informational metadata. Hardcoding
  // a loopback address here would record the wrong client address on every
  // remote deployment — a mistake that is invisible until someone reads the
  // server's connection list. An empty value is what the config path has used
  // since P1 and is accepted by the server.
  @protocol.Payload::request(type_name, @utf8.encode(body), headers, "").encode()
}

///|
/// Decode a reply message into an envelope, mapping a malformed frame to
/// `Protocol` instead of letting the protobuf reader's error escape.
fn decode_payload(
  bytes : Bytes,
  context : String,
) -> @protocol.Payload raise @types.NacosError {
  let decoded = Some(@protocol.Payload::decode(bytes)) catch { _ => None }
  match decoded {
    Some(payload) => payload
    None => {
      let detail = "cannot decode the reply envelope for " + context
      raise @types.NacosError::Protocol(detail)
    }
  }
}

///|
/// Perform one unary call and return the reply envelope.
async fn unary_call(
  channel : @net.MuxChannel,
  type_name : String,
  body : String,
  headers : Map[String, String],
  timeout_ms : Int32,
) -> @protocol.Payload raise @types.NacosError {
  let reply = channel.unary(
    REQUEST_PATH,
    encode_request(type_name, body, headers),
    timeout_millis=timeout_ms,
  ) catch {
    err => {
      let detail = "gRPC call " + type_name + " failed: " + err.to_string()
      raise @types.NacosError::Transport(detail)
    }
  }
  if reply.grpc_status != 0 {
    let detail = "gRPC status " +
      reply.grpc_status.to_string() +
      " on " +
      type_name +
      ": " +
      reply.grpc_message
    raise @types.NacosError::Transport(detail)
  }
  if reply.messages.length() == 0 {
    raise @types.NacosError::Protocol("empty gRPC reply for " + type_name)
  }
  decode_payload(reply.messages[0], type_name)
}

///|
/// Exchange the configured credentials for an access token and store it.
///
/// Runs at `connect`, on every reconnect, and again whenever the TTL is about to
/// run out (see `headers_for_request`). Reconnecting is not enough on its own:
/// a client whose link stays up for longer than the token lives would otherwise
/// keep presenting an expired one and see every request rejected.
async fn Core::refresh_headers(
  self : Core,
  addr : @types.ServerAddr,
) -> Unit raise @types.NacosError {
  match self.options.auth {
    @types.NoAuth => {
      self.headers.val = Map([])
      self.token_refresh_at.val = None
    }
    @types.UsernamePassword(user, secret) => {
      let session = @auth.login(
        addr.http_base(self.options.context_path),
        user,
        secret,
        timeout_ms=self.options.connect_timeout_ms,
      )
      let headers : Map[String, String] = Map([])
      if session.access_token != "" {
        // The name Nacos reads on the server side; it is not an HTTP header,
        // it rides in `Payload.metadata.headers`.
        headers["accessToken"] = session.access_token
      }
      self.headers.val = headers
      // Renew a minute before the server would reject it. `tokenTtl` is in
      // seconds and `-1` means the server has expiry disabled, so anything
      // non-positive leaves nothing to schedule.
      let ttl_ms = session.token_ttl_seconds * 1000L
      self.token_refresh_at.val = if ttl_ms <= 0L {
        None
      } else {
        let margin = if ttl_ms > 120000L { 60000L } else { ttl_ms / 2L }
        Some(@async.now() + ttl_ms - margin)
      }
    }
  }
}

///|
/// Headers for one outgoing request, renewing the token first when it is due.
///
/// A Nacos token lives five hours by default and the server checks it on every
/// request, so a long-lived idle connection would otherwise start failing every
/// call once the TTL passed — with no disconnect to trigger the reconnect-time
/// login. Checking on the request path is cheap and cannot drift from a timer.
async fn Core::headers_for_request(
  self : Core,
  addr : @types.ServerAddr,
) -> Map[String, String] raise @types.NacosError {
  match self.token_refresh_at.val {
    Some(refresh_at) =>
      if @async.now() >= refresh_at {
        self.refresh_headers(addr)
      }
    None => ()
  }
  self.headers.val
}

///|
/// The server this client is currently pointed at.
fn Core::current_addr(self : Core) -> @types.ServerAddr {
  let servers = self.options.servers
  let index = self.addr_index.val
  if index >= 0 && index < servers.length() {
    servers[index]
  } else {
    servers[0]
  }
}

///|
/// Advance to the next configured server, wrapping around.
///
/// A single-node deployment has a one-entry list, so this is a no-op there —
/// the client keeps retrying the only server it was given, which is what an
/// operator running one Nacos expects.
fn Core::next_addr(self : Core) -> @types.ServerAddr {
  let count = self.options.servers.length()
  if count == 0 {
    return self.current_addr()
  }
  self.addr_index.val = (self.addr_index.val + 1) % count
  self.current_addr()
}

///|
/// Open a connection and start its supervisor.
///
/// Tries every configured server once before giving up: an operator who listed
/// three servers meant it, and failing on the first dead one would make the list
/// decorative. The supervisor is only started once a link exists, so a client
/// that never connects never leaves a retry loop running behind a thrown error.
pub async fn[G] Connection::connect(
  options : @types.NacosOptions,
  group : @async.TaskGroup[G],
) -> Connection raise @types.NacosError {
  if options.servers.length() == 0 {
    raise @types.NacosError::Transport(
      "at least one server address is required",
    )
  }
  let core = Core::new(options)
  let mut last_error : @types.NacosError? = None
  let mut attempt = 0
  let mut link : Link? = None
  while attempt < options.servers.length() && link is None {
    let addr = core.current_addr()
    let generation = core.generation.val + 1
    // Login per candidate, not once up front: with several servers the first
    // one's HTTP endpoint may be down even though a later node is healthy, and
    // failing the whole connect on that would make the server list useless
    // under auth.
    let opened : Result[Link, @types.NacosError] = try {
      core.refresh_headers(addr)
      Ok(open_link(core, addr, generation, group))
    } catch {
      err => Err(err)
    }
    match opened {
      Ok(value) => link = Some(value)
      Err(err) => {
        last_error = Some(err)
        let _ = core.next_addr()
      }
    }
    attempt = attempt + 1
  }
  match link {
    Some(value) => core.install(value)
    None =>
      match last_error {
        Some(err) => raise err
        None => raise @types.NacosError::Transport("no server could be reached")
      }
  }
  // The supervisor owns reconnection; the heartbeat keeps an idle connection
  // from being ejected for silence; the dispatcher is the single reader of the
  // push stream. All three live in the caller's group and are cancelled by
  // `close`.
  let supervisor = group.spawn(() => supervise(core, group), no_wait=true)
  let heartbeat = group.spawn(() => heartbeat_loop(core), no_wait=true)
  let dispatcher = group.spawn(() => dispatch_loop(core), no_wait=true)
  core.tasks.val = [supervisor, heartbeat, dispatcher]
  { core, }
}

///|
/// Build one link: socket, read pump, handshake.
///
/// The pump starts before the handshake because the handshake is unary calls
/// that make no progress without something reading frames. Every failure below
/// releases both the socket and the pump — a half-open channel keeps the read
/// blocked, which would leak a fd and a task on every failed attempt.
async fn[G] open_link(
  core : Core,
  addr : @types.ServerAddr,
  generation : Int32,
  group : @async.TaskGroup[G],
) -> Link raise @types.NacosError {
  let channel = @net.MuxChannel::connect(addr.host, addr.grpc_port()) catch {
    err => {
      let detail = "cannot reach " +
        addr.to_string() +
        " (gRPC port " +
        addr.grpc_port().to_string() +
        "): " +
        err.to_string()
      raise @types.NacosError::Transport(detail)
    }
  }
  let pump = group.spawn(
    () => {
      channel.read_pump()
      // The pump only returns when the socket is gone, so this is the most
      // reliable disconnect signal available — it fires before any request has a
      // chance to fail. It reports its own exit (`mark_pump_exited`) rather
      // than cancelling itself through `mark_lost`.
      core.mark_pump_exited(generation)
    },
    no_wait=true,
  )
  errdefer {
    pump.cancel()
    channel.close()
  }
  let (stream, connection_id) = run_handshake(core, channel)
  { channel, stream, connection_id, generation, addr, pump, }
}

///|
/// The part of `open_link` that runs once the socket is up: server check, then
/// the stream setup. Split out so the caller can close the channel on any
/// failure without repeating `close()` at every raise site.
async fn run_handshake(
  core : Core,
  channel : @net.MuxChannel,
) -> (@net.BidiStream, String) raise @types.NacosError {
  let headers = core.headers.val
  let options = core.options
  // Step 2: the only call the server accepts before registration.
  let check = unary_call(
    channel,
    "ServerCheckRequest",
    @protocol.server_check_body(next_request_id()),
    headers,
    options.connect_timeout_ms,
  )
  let check_type = check.type_name()
  if check_type != "ServerCheckResponse" {
    let detail = "expected ServerCheckResponse but the server sent " +
      check_type
    raise @types.NacosError::Protocol(detail)
  }
  let info = @protocol.parse_server_check(check.json_text())
  if info.connection_id == "" {
    raise @types.NacosError::Protocol(
      "ServerCheckResponse carries no connectionId",
    )
  }
  // Step 3-4: setup rides the bi-directional stream, not a unary call.
  let stream = channel.open_bidi(BIDI_PATH)
  let ability_table : Map[String, Bool]? = if info.support_ability_negotiation {
    Some(Map([]))
  } else {
    None
  }
  let labels : Map[String, String] = Map([])
  labels["module"] = "naming"
  let setup_body = @protocol.connection_setup_body(
    next_request_id(),
    CLIENT_VERSION,
    options.namespace_id,
    labels,
    ability_table,
  )
  stream.send(encode_request("ConnectionSetupRequest", setup_body, headers)) catch {
    err => {
      let detail = "cannot send the connection setup: " + err.to_string()
      raise @types.NacosError::Transport(detail)
    }
  }
  // Step 5: wait for a definite ack when the server offers one, otherwise give
  // the registration a moment before the first business request.
  if info.support_ability_negotiation {
    await_setup_ack(stream, options.connect_timeout_ms)
  } else {
    @async.sleep(LEGACY_SETTLE_MS)
  }
  (stream, info.connection_id)
}

///|
/// Wait for `SetupAckRequest` on the push stream.
///
/// A timeout is not fatal: the server registers the connection before it sends
/// the ack, so the first request will work either way. Treat the ack as
/// confirmation, not as permission.
async fn await_setup_ack(
  stream : @net.BidiStream,
  timeout_ms : Int32,
) -> Unit noraise {
  // `with_timeout_opt` would otherwise force `Error` into this signature; a
  // read that fails is the same outcome as one that times out here.
  let received : Bytes?? = @async.with_timeout_opt(timeout_ms, () => {
    stream.recv()
  }) catch {
    _ => None
  }
  match received {
    Some(Some(bytes)) => {
      // Any frame here means the stream is live. Decode leniently: an unknown
      // first push must not fail the connection.
      let _ = @protocol.parse_setup_ack(
        decode_payload(bytes, "SetupAck").json_text(),
      ) catch {
        _ => ()
      }
    }
    _ =>
      // No ack in time. The server registers the connection before it would
      // send one, so the connection is usable regardless — the ack is
      // confirmation, not permission.
      ()
  }
}

///|
/// Send one request and hand back the whole reply envelope.
///
/// `request` throws the body away because a caller that only reads `resultCode`
/// has no use for it — but a config fetch does: the content and its md5 live in
/// the body, and there is no way to recover them from the header. Both entry
/// points share this one implementation so there is a single timeout and
/// single error-mapping story rather than two that drift apart.
///
/// A request that fails is **not** retried, even when the link turns out to be
/// dead. Nacos' own runtime guide is explicit about why: after a timeout the
/// client cannot tell whether the server applied a write, so replaying it could
/// publish the same config twice or resurrect a deletion. Reads that care about
/// availability are retried one layer up, where "is this operation idempotent"
/// is actually known.
pub async fn Connection::request_payload(
  self : Connection,
  type_name : String,
  body : String,
  timeout_ms : Int32,
) -> @protocol.Payload raise @types.NacosError {
  let link = self.core.await_link(timeout_ms)
  // May refresh the access token; that failure is this request's failure, and
  // is clearer than sending a credential the server is about to reject. Use the
  // address of the link actually in use: after a `ConnectResetRequest` redirect
  // it can differ from `current_addr()`.
  let headers = self.core.headers_for_request(link.addr)
  let result : Result[@protocol.Payload, @types.NacosError] = Ok(
    unary_call(link.channel, type_name, body, headers, timeout_ms),
  ) catch {
    err => Err(err)
  }
  match result {
    Ok(payload) => payload
    Err(err) => {
      // Nudge the supervisor to look at the link; it decides whether the pump
      // is actually gone. A failed call on a healthy connection (a timeout on
      // a slow server) must not tear the connection down.
      self.core.wake.signal()
      raise err
    }
  }
}

///|
/// Send one request and parse the response header.
///
/// The caller still has to look at `ResponseMeta::is_success()`: a Nacos
/// business failure arrives as a well-formed response with `resultCode = 500`,
/// not as a gRPC error.
pub async fn Connection::request(
  self : Connection,
  type_name : String,
  body : String,
  timeout_ms : Int32,
) -> @protocol.ResponseMeta raise @types.NacosError {
  let payload = self.request_payload(type_name, body, timeout_ms)
  @protocol.parse_response_meta(payload.json_text())
}

///|
/// The next server push, or `None` when nothing arrives within `timeout_ms`.
///
/// Pushes are unsolicited, so a timeout is the normal case for an idle client —
/// it is not an error.
pub async fn Connection::next_push(
  self : Connection,
  timeout_ms : Int32,
) -> @protocol.Payload? raise @types.NacosError {
  if self.core.closed.val {
    raise @types.NacosError::Closed
  }
  // Control messages never reach this queue: the dispatcher answers them
  // itself, because a client that only reads configs still has to answer the
  // server's liveness probes.
  let received : @protocol.Payload? = @async.with_timeout_opt(timeout_ms, () => {
    self.core.pushes.get()
  }) catch {
    _ => None
  }
  match received {
    Some(payload) => Some(payload)
    None =>
      if self.core.closed.val {
        raise @types.NacosError::Closed
      } else {
        None
      }
  }
}

///|
/// The next service-instance push, or `None` when nothing arrives within
/// `timeout_ms`.
///
/// Separate from `next_push` because the two halves of the API have separate
/// consumers: a config subscriber filtering instance pushes out of a shared
/// queue would drop them for the naming consumer, and vice versa. The dispatcher
/// routes each push to exactly one of the two queues.
pub async fn Connection::next_naming_push(
  self : Connection,
  timeout_ms : Int32,
) -> @protocol.Payload? raise @types.NacosError {
  if self.core.closed.val {
    raise @types.NacosError::Closed
  }
  let received : @protocol.Payload? = @async.with_timeout_opt(timeout_ms, () => {
    self.core.naming_pushes.get()
  }) catch {
    _ => None
  }
  match received {
    Some(payload) => Some(payload)
    None =>
      if self.core.closed.val {
        raise @types.NacosError::Closed
      } else {
        None
      }
  }
}

///|
pub fn Connection::connection_id(self : Connection) -> String {
  match self.core.link.val {
    Some(link) => link.connection_id
    None => ""
  }
}

///|
/// The server currently in use, e.g. `10.0.0.7:8848`; empty while disconnected.
///
/// Worth reading on a cluster: after a failover this is the only way to tell
/// which node the client ended up on.
pub fn Connection::current_server(self : Connection) -> String {
  match self.core.link.val {
    Some(link) => link.addr.to_string()
    None => ""
  }
}

///|
/// How many times this client has successfully connected.
///
/// Starts at 1 and rises on every reconnect. Anything the client told the
/// server — config subscriptions above all — is scoped to *one* connection and
/// is gone once this number moves, which is how the config layer knows it has
/// to re-register. See `ConfigService::resubscribe_all`.
pub fn Connection::generation(self : Connection) -> Int32 {
  self.core.generation.val
}

///|
/// Wait for the next successfully installed link and return its generation.
///
/// Unlike `generation`, which a caller has to poll, this is the notification
/// the recovery task uses to replay server-side state as soon as a reconnect
/// completes. Closing the connection also closes the queue, which wakes the
/// waiter with an error rather than leaving a task parked forever.
pub async fn Connection::next_generation(
  self : Connection,
) -> Int32 raise @types.NacosError {
  self.core.generation_events.get() catch {
    _ => raise @types.NacosError::Closed
  }
}

///|
/// Consecutive failed reconnect attempts; 0 while connected or after a success.
///
/// A number that keeps climbing is the difference between "the server blinked"
/// and "the address is wrong", and it is the cheapest way to tell them apart
/// from a health endpoint.
pub fn Connection::consecutive_failures(self : Connection) -> Int32 {
  self.core.consecutive_failures.val
}

///|
/// Why the last reconnect attempt failed; empty if none has.
///
/// A client that cannot reconnect is otherwise inaudible — the supervisor
/// retries forever and there is no caller to throw at — so this is the one place
/// the reason survives.
pub fn Connection::last_reconnect_error(self : Connection) -> String {
  self.core.last_reconnect_error.val
}

///|
/// Whether the client is connected right now, as opposed to mid-reconnect.
pub fn Connection::is_connected(self : Connection) -> Bool {
  !self.core.closed.val && self.core.link.val is Some(_)
}

///|
/// Tear the connection down. Idempotent: a second call is a no-op rather than a
/// double close on an already-released socket.
///
/// Background tasks are cancelled explicitly rather than left to notice the
/// flag. The supervisor can be asleep for the full backoff cap, and a task group
/// cannot return while one of its tasks is parked — see `docs/DESIGN.md` §9.1.
///
/// What this still does **not** do is unblock a read already in flight on the
/// socket. Verified against `moonbitlang/async` 0.22.5: `Tcp::close` →
/// `IoHandle::close` detaches the fd from the event loop and closes it, but
/// never wakes the coroutine parked on that read, so it stays parked until the
/// *peer* closes. The practical consequence: after `close()` this client stops
/// accepting work and holds no fd, but an enclosing `with_task_group` will not
/// return while the server keeps the connection open.
pub fn Connection::close(self : Connection) -> Unit {
  if self.core.closed.val {
    return
  }
  self.core.closed.val = true
  for task in self.core.tasks.val {
    task.cancel()
  }
  match self.core.link.val {
    Some(link) => {
      link.pump.cancel()
      link.channel.close()
      self.core.link.val = None
    }
    None => ()
  }
  // Wake anything parked on `await_link` or `next_push` so it sees `closed`
  // rather than waiting out its timeout.
  //
  // `await_link` polls the flag every 10ms, but `next_push` /
  // `next_naming_push` park on the queue itself; closing the queues makes a
  // waiting `get` fail immediately (draining whatever is already buffered),
  // which both readers turn into `NacosError::Closed`. Without this a
  // `next_push(30_000)` would keep an enclosing task group alive for the full
  // timeout after `close()`.
  self.core.pushes.close()
  self.core.naming_pushes.close()
  self.core.generation_events.close()
  self.core.wake.broadcast()
}

///|
pub fn Connection::is_closed(self : Connection) -> Bool {
  self.core.closed.val
}
