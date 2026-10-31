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
const CLIENT_VERSION : String = "moon-nacos-client/0.1.0"

///|
/// How long the legacy handshake waits for the server to register the
/// connection. The server registers synchronously inside its stream handler, but
/// the write only queues the bytes — the official client sleeps 100ms here for
/// the same reason instead of inventing a stronger guarantee.
const LEGACY_SETTLE_MS : Int32 = 100

///|
/// One live connection to a Nacos server.
///
/// Holds the multiplexed channel (many concurrent calls over one TCP connection)
/// and the push stream. Both must outlive every request, so `Connection` owns
/// them rather than borrowing.
pub struct Connection {
  channel : @net.MuxChannel
  stream : @net.BidiStream
  connection_id : String
  /// Headers attached to every outgoing payload, including the auth token.
  headers : Map[String, String]
  /// The frame pump. Kept so `close()` can cancel it — see `close`.
  pump : @async.Task[Unit]
  closed : Ref[Bool]
}

///|
/// Encode one request into a gRPC message body.
fn encode_request(
  type_name : String,
  body : String,
  headers : Map[String, String],
) -> Bytes {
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
/// Open a connection and run the full handshake.
///
/// `group` owns the read pump: the channel cannot make progress without a task
/// reading frames off the socket, and tying that task to the caller's task group
/// is what guarantees `close()` leaves no orphan behind.
pub async fn[G] Connection::connect(
  addr : @types.ServerAddr,
  options : @types.NacosOptions,
  group : @async.TaskGroup[G],
  headers : Map[String, String],
) -> Connection raise @types.NacosError {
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
  let pump = group.spawn(() => channel.read_pump(), no_wait=true)
  // Every failure below must release the socket *and* the pump: a half-open
  // channel keeps the read blocked, which would leak both a fd and a task on
  // every failed connect attempt.
  errdefer {
    pump.cancel()
    channel.close()
  }
  let (stream, connection_id) = run_handshake(channel, options, headers)
  { channel, stream, connection_id, headers, pump, closed: Ref(false), }
}

///|
/// The part of `connect` that runs once the socket is up: server check, then the
/// stream setup. Split out so the caller can close the channel on any failure
/// without repeating `close()` at every raise site.
async fn run_handshake(
  channel : @net.MuxChannel,
  options : @types.NacosOptions,
  headers : Map[String, String],
) -> (@net.BidiStream, String) raise @types.NacosError {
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
  let setup_body = @protocol.connection_setup_body(
    next_request_id(),
    CLIENT_VERSION,
    options.namespace_id,
    Map([]),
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
pub async fn Connection::request_payload(
  self : Connection,
  type_name : String,
  body : String,
  timeout_ms : Int32,
) -> @protocol.Payload raise @types.NacosError {
  if self.closed.val {
    raise @types.NacosError::Closed
  }
  unary_call(self.channel, type_name, body, self.headers, timeout_ms)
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
/// The next server push, or `None` when the stream ends or nothing arrives
/// within `timeout_ms`.
///
/// Pushes are unsolicited, so a timeout is the normal case for an idle client —
/// it is not an error.
pub async fn Connection::next_push(
  self : Connection,
  timeout_ms : Int32,
) -> @protocol.Payload? raise @types.NacosError {
  if self.closed.val {
    raise @types.NacosError::Closed
  }
  let received : Bytes?? = @async.with_timeout_opt(timeout_ms, () => {
    self.stream.recv()
  }) catch {
    _ => None
  }
  match received {
    Some(Some(bytes)) => Some(decode_payload(bytes, "server push"))
    _ => None
  }
}

///|
pub fn Connection::connection_id(self : Connection) -> String {
  self.connection_id
}

///|
/// Tear the connection down. Idempotent: a second call is a no-op rather than a
/// double close on an already-released socket.
///
/// What this does **not** do is unblock the read pump. Verified against
/// `moonbitlang/async` 0.22.5: `Tcp::close` → `IoHandle::close` detaches the fd
/// from the event loop and closes it, but never wakes the coroutine parked on
/// that read, so the pump stays parked until the *peer* closes the connection.
/// Cancelling the pump first only marks it cancelled — it does not interrupt a
/// read already in flight either.
///
/// The practical consequence: after `close()` this client stops accepting work
/// and holds no fd, but an enclosing `with_task_group` will not return while the
/// server keeps the connection open. See `docs/DESIGN.md` §9.1 for how callers are
/// expected to structure shutdown.
pub fn Connection::close(self : Connection) -> Unit {
  if self.closed.val {
    return
  }
  self.closed.val = true
  self.pump.cancel()
  self.channel.close()
}

///|
pub fn Connection::is_closed(self : Connection) -> Bool {
  self.closed.val
}
