// Keeping the connection alive: supervision, heartbeat, and the single reader
// of the push stream.
//
// Three tasks run for as long as the client does, all spawned in
// `Connection::connect` and cancelled by `Connection::close`:
//
//   supervise     decides when to reconnect and rebuilds the link
//   heartbeat     sends the probe that stops the server ejecting an idle client
//   dispatch      the only reader of the push stream; answers control messages
//                 and queues business pushes for `next_push`
//
// They are separate rather than one loop because their failure modes differ: a
// heartbeat that times out means the link is dead, while a push stream that
// ends means the same thing one layer down — and merge them and a slow
// heartbeat would start delaying push delivery.

///|
/// How often the supervisor looks at a link it believes is healthy.
///
/// `Cond` signals can be missed (a signal with no waiter is dropped), so the
/// supervisor wakes on a timer as well. 200ms is the granularity at which a
/// dead connection is noticed when the pump died silently.
const SUPERVISE_TICK_MS : Int32 = 200

///|
/// Time between liveness probes.
///
/// The server ejects a connection after `KEEP_ALIVE_TIME` (20s) of not
/// *receiving* anything, and it does not count gRPC PING frames — only payloads
/// dispatch through a registered handler. 15s leaves a 5s margin for a probe
/// that is slow or lost.
const HEARTBEAT_INTERVAL_MS : Int32 = 15000

///|
/// How long a probe may take before the link counts as dead.
const HEARTBEAT_TIMEOUT_MS : Int32 = 5000

///|
/// How often the dispatcher re-checks which link it should be reading from.
///
/// A push stream read blocks until the server sends something, so without this
/// the dispatcher would stay parked on a stream that a reconnect already
/// replaced. A timeout here is the normal case, not an error.
const DISPATCH_TICK_MS : Int32 = 250

///|
/// How long the dispatcher waits before looking again when there is no link.
const DISPATCH_IDLE_MS : Int32 = 50

///|
/// A value in `[0, 1)` used to spread reconnects.
///
/// Not a real generator: `@async.now()` has millisecond resolution and the only
/// requirement is that a fleet which dropped together does not come back in
/// lockstep. Pulling in a PRNG for this would be more code than the problem
/// deserves.
fn jitter_roll() -> Double {
  let now = @async.now()
  (now % 1000).to_double() / 1000.0
}

///|
/// The reconnect policy implied by the client's options.
fn Core::backoff(self : Core) -> BackoffPolicy {
  let initial = self.options.reconnect_initial_ms
  let cap = self.options.reconnect_max_ms
  let effective_cap = if cap < initial { initial } else { cap }
  BackoffPolicy::new(initial_ms=initial, max_ms=effective_cap)
}

///|
/// Watch the link and rebuild it when it dies. Runs until the client closes.
///
/// The two arms are deliberately asymmetric: a **live** link is only inspected
/// (never torn down on suspicion), while a **missing** link is retried with
/// backoff forever. Giving up after N attempts would mean a client that
/// outlives a server restart silently stops working, which is the failure this
/// whole file exists to prevent.
async fn[G] supervise(core : Core, group : @async.TaskGroup[G]) -> Unit {
  let policy = core.backoff()
  let mut attempt = 0
  while !core.closed.val {
    match core.link.val {
      None => {
        if attempt > 0 {
          @async.sleep(policy.jittered_delay_ms(attempt - 1, jitter_roll()))
        }
        if core.closed.val {
          break
        }
        let outcome : Result[Unit, @types.NacosError] = Ok(
          reconnect_once(core, group),
        ) catch {
          err => Err(err)
        }
        match outcome {
          Ok(_) => {
            attempt = 0
            core.consecutive_failures.val = 0
          }
          // The library does not log. What a retry loop learns is exposed
          // through `Connection::last_reconnect_error` instead, so a caller
          // that cares can surface it on its own terms rather than having this
          // layer decide where stderr goes.
          Err(err) => {
            attempt = attempt + 1
            core.consecutive_failures.val = attempt
            core.last_reconnect_error.val = err.to_string()
          }
        }
      }
      Some(link) => {
        let _ = @async.with_timeout_opt(SUPERVISE_TICK_MS, () => {
          core.wake.wait()
        }) catch {
          _ => None
        }
        // A pump that has returned takes the link with it. Checking here (as
        // well as in the pump itself) closes the window where the pump died
        // before the link was published.
        let finished = link.pump.try_wait() catch { _ => Some(()) }
        if finished is Some(_) {
          core.mark_lost(link.generation)
        }
      }
    }
  }
}

///|
/// Build a replacement link, preferring a server the last `ConnectResetRequest`
/// asked for over the next one in the list.
async fn[G] reconnect_once(
  core : Core,
  group : @async.TaskGroup[G],
) -> Unit raise @types.NacosError {
  let addr = match core.reset_target.val {
    Some(target) => {
      // Consumed once: if that server is also unreachable, the next attempt
      // should go back to walking the configured list rather than pinning
      // forever on an address we were merely redirected to.
      core.reset_target.val = None
      core.addr_index.val = 0
      target
    }
    None => core.next_addr()
  }
  // Refresh before dialling: a token that expired during the outage would make
  // the handshake succeed and every request after it fail. Use the address we
  // are about to dial, which may be a ConnectReset redirect rather than the
  // current entry of the configured list.
  core.refresh_headers(addr)
  let generation = core.generation.val + 1
  let link = open_link(core, addr, generation, group)
  core.install(link)
}

///|
/// Send a liveness probe often enough that the server never considers this
/// connection idle.
///
/// Failure here is the earliest reliable signal that the link is dead: the pump
/// may sit in a blocking read for minutes on a half-open TCP connection, while
/// a probe fails in seconds.
async fn heartbeat_loop(core : Core) -> Unit {
  while !core.closed.val {
    @async.sleep(HEARTBEAT_INTERVAL_MS)
    if core.closed.val {
      break
    }
    match core.link.val {
      None => ()
      Some(link) => {
        // Use the same token-renewal path as ordinary requests: an idle
        // client's heartbeat must not keep presenting a credential that
        // expired hours ago.
        let headers : Result[Map[String, String], @types.NacosError] = Ok(
          core.headers_for_request(link.addr),
        ) catch {
          err => Err(err)
        }
        match headers {
          Err(_) => core.mark_lost(link.generation)
          Ok(headers) => {
            let probe : Result[@protocol.Payload, @types.NacosError] = Ok(
              unary_call(
                link.channel,
                "HealthCheckRequest",
                @protocol.health_check_body(next_request_id()),
                headers,
                HEARTBEAT_TIMEOUT_MS,
              ),
            ) catch {
              err => Err(err)
            }
            match probe {
              Err(_) => core.mark_lost(link.generation)
              Ok(payload) => {
                // A transport-level reply is not enough: the server can answer
                // a protocol-level failure (an expired token, an unregistered
                // connection) inside a well-formed payload. Treat only a
                // success result as proof the link is alive.
                let meta : Result[@protocol.ResponseMeta, @types.NacosError] = Ok(
                  @protocol.parse_response_meta(payload.json_text()),
                ) catch {
                  err => Err(err)
                }
                match meta {
                  Ok(meta) =>
                    if !meta.is_success() {
                      core.mark_lost(link.generation)
                    }
                  Err(_) => core.mark_lost(link.generation)
                }
              }
            }
          }
        }
      }
    }
  }
}

///|
/// Read the push stream and route each message.
///
/// One reader, always. Two would each take half the pushes and neither would
/// see them all — the same reason `next_push` is documented as single-consumer.
async fn dispatch_loop(core : Core) -> Unit {
  while !core.closed.val {
    match core.link.val {
      None => @async.sleep(DISPATCH_IDLE_MS)
      Some(link) => {
        let received : Bytes?? = @async.with_timeout_opt(DISPATCH_TICK_MS, () => {
          link.stream.recv()
        }) catch {
          _ => None
        }
        match received {
          Some(Some(bytes)) => handle_push(core, link, bytes)
          // The stream ended: the server closed it, so the link is gone even
          // if the socket has not noticed yet.
          Some(None) => core.mark_lost(link.generation)
          None => ()
        }
      }
    }
  }
}

///|
/// Route one pushed frame.
///
/// Two steps, in this order: acknowledge if the server is waiting for an answer,
/// then deliver. Reversing them would let a slow consumer delay the ack past the
/// server's retry deadline, which shows up as duplicate notifications — the
/// server has no way to know the first one arrived.
async fn handle_push(core : Core, link : Link, bytes : Bytes) -> Unit {
  let decoded = Some(decode_payload(bytes, "server push")) catch { _ => None }
  match decoded {
    None => ()
    Some(payload) => {
      let type_name = payload.type_name()
      let body = payload.json_text()
      match @protocol.response_type_for(type_name) {
        Some(response_type) => {
          let request_id = @protocol.request_id_of(body) catch { _ => "" }
          send_control(
            core,
            link,
            response_type,
            @protocol.acknowledgement_body(request_id),
          )
        }
        // A push that expects no reply at all. Nothing in the 2.x protocol is
        // like that today — config and instance notifications both want an ack
        // — but the dispatcher must not assume it.
        None => ()
      }
      if @protocol.is_control_message(type_name) {
        handle_control(core, link, body, type_name)
      } else if @protocol.is_naming_push(type_name) {
        // Instance pushes go to their own queue: the config consumer filters
        // on its own type and would throw these away, and the naming consumer
        // never looks at the config queue.
        let _ = core.naming_pushes.try_put(payload) catch { _ => false }
      } else {
        // Business pushes are queued for `next_push`. `try_put` cannot block
        // here: this task also owns acknowledging pushes, and blocking on a
        // full queue would stop the client from telling the server it received
        // anything.
        let _ = core.pushes.try_put(payload) catch { _ => false }
      }
    }
  }
}

///|
/// Act on a server-started control message.
///
/// The reply has already gone out in `handle_push`; this is the part that
/// changes client state.
fn handle_control(
  core : Core,
  link : Link,
  body : String,
  type_name : String,
) -> Unit {
  match type_name {
    "ConnectResetRequest" => {
      // The server wants this connection gone. Honour any redirect it offered,
      // then drop the link; the supervisor rebuilds it.
      let hint = @protocol.parse_connect_reset(body) catch {
        _ => { connection_id: "", server_host: "", server_port: 0, }
      }
      if hint.server_host != "" && hint.server_port > 0 {
        // `serverPort` is the HTTP port, same as `ServerAddr::port` — the
        // official client adds the 1000 offset itself after reading this.
        core.reset_target.val = Some({
          host: hint.server_host,
          port: hint.server_port,
        })
      }
      core.mark_lost(link.generation)
    }
    // `ClientDetectionRequest` needs only its ack, which has been sent.
    // `HealthCheckResponse` and `SetupAckRequest` are informational.
    _ => ()
  }
}

///|
/// Best-effort reply on the push stream.
///
/// A failure is dropped rather than propagated: this runs inside the dispatcher,
/// and the only thing a write failure would tell us is what the pump already
/// reports — the link is gone.
async fn send_control(
  core : Core,
  link : Link,
  type_name : String,
  body : String,
) -> Unit {
  // Acknowledgements are requests too: the token can expire while the stream
  // stays open. Refresh best-effort; a failure here is equivalent to a write
  // failure and the link report will surface it.
  let headers : Map[String, String] = core.headers_for_request(link.addr) catch {
    _ => core.headers.val
  }
  let _ = link.stream.send(encode_request(type_name, body, headers)) catch {
    _ => ()
  }
}
