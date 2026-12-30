// The mutable half of a connection.
//
// `Connection` used to hold the channel directly, which made a reconnect
// impossible: the channel is created once in `connect` and the value is shared
// with every caller, so there is no slot to swap a fresh one into. Everything
// that changes over the life of a client lives here instead, behind `Ref`s, and
// `Connection` is a thin handle onto it.
//
// The rule that keeps this honest: **a link is replaced, never patched**. A
// reconnect builds a whole new `Link` (channel, stream, id, pump) and publishes
// it in one assignment. There is no moment where a caller can observe a new
// channel paired with an old stream.

///|
/// One live connection: everything that dies when the socket does.
///
/// `generation` rises by one per successful connect. It is how the rest of the
/// client learns that its assumptions (server-side subscriptions, the md5 it
/// recorded) no longer hold — see `Connection::generation`.
priv struct Link {
  channel : @net.MuxChannel
  stream : @net.BidiStream
  connection_id : String
  generation : Int32
  addr : @types.ServerAddr
  /// Kept so the link can cancel its own pump when it is superseded.
  pump : @async.Task[Unit]
}

///|
/// Every piece of state shared between the caller, the supervisor, the
/// heartbeat and the push dispatcher.
///
/// All fields are references, so a `Core` copy is a handle, not a snapshot —
/// which is what lets the tasks spawned in `connect` keep talking about the
/// same client after the original stack frame is gone.
priv struct Core {
  options : @types.NacosOptions
  /// Which entry of `options.servers` is in use; advances on every reconnect so
  /// a dead server is not retried forever while its peers are healthy.
  addr_index : Ref[Int32]
  link : Ref[Link?]
  generation : Ref[Int32]
  /// One event per published link, carrying its generation.
  ///
  /// `generation` alone is only useful to a caller that actually makes another
  /// request: service discovery found out the hard way that a process which
  /// registered an instance and then went idle never learns that the server
  /// dropped it. This queue is the *push* half of that signal — the recovery
  /// task parked on it re-registers instances and listeners immediately after
  /// a new link is installed, without waiting for application traffic.
  generation_events : @aqueue.Queue[Int32]
  /// Rebuilt on every reconnect when credentials are configured: the access
  /// token has a TTL and the server checks it per request.
  headers : Ref[Map[String, String]]
  /// When the access token should be renewed, in milliseconds on the
  /// `@async.now()` clock. `None` when auth is off or the server reported no
  /// TTL, in which case there is nothing to schedule.
  ///
  /// Checked before every request, not on a timer: a client can sit idle for
  /// hours, and the first request after the token expires is exactly the one
  /// that must not go out with a stale credential.
  token_refresh_at : Ref[Int64?]
  /// Business pushes read off the stream by the dispatcher, waiting for
  /// `next_push`. Unbounded on purpose: the alternative is dropping config
  /// changes when a caller is slow, and a missed change is worse than a little
  /// memory.
  pushes : @aqueue.Queue[@protocol.Payload]
  /// Service-instance pushes, on their own queue.
  ///
  /// The two halves of the API share one stream but have separate consumers —
  /// `next_change` and the naming equivalent — and a single queue would let each
  /// consumer take the other's messages and drop them. Routing happens in the
  /// dispatcher, once, on `metadata.type`.
  naming_pushes : @aqueue.Queue[@protocol.Payload]
  /// Signalled whenever the link drops, so the supervisor does not have to
  /// poll. Signals can be missed when nobody is waiting, so the supervisor
  /// also wakes on a timer — see `supervise`.
  wake : @cond_var.Cond
  /// A server the last `ConnectResetRequest` asked us to move to, consumed by
  /// the next reconnect. Not part of `options` because it is a one-shot hint,
  /// not a configuration change.
  reset_target : Ref[@types.ServerAddr?]
  closed : Ref[Bool]
  /// Consecutive failed reconnect attempts; back to 0 once one succeeds.
  ///
  /// Exposed instead of logged. This layer has no opinion about where a host
  /// application's diagnostics go, but "why did it not come back" is the first
  /// question asked during an incident and guessing at it from the outside is
  /// hopeless.
  consecutive_failures : Ref[Int32]
  /// The most recent reconnect failure, or empty if there has not been one.
  last_reconnect_error : Ref[String]
  /// Background tasks, kept so `close` can cancel them rather than leaving the
  /// supervisor asleep for 30s inside a task group the caller wants to leave.
  tasks : Ref[Array[@async.Task[Unit]]]
}

///|
extern "C" fn ensure_winsock_link() = "moon_nacos_ensure_winsock_link"

///|
fn Core::new(options : @types.NacosOptions) -> Core {
  // See win_link.c: keeps ws2_32 linked on Windows when only `close_fd` is
  // referenced (upstream async 0.22.5 stub lacks the pragma).
  ensure_winsock_link()
  {
    options,
    addr_index: Ref(0),
    link: Ref(None),
    generation: Ref(0),
    generation_events: @aqueue.Queue(kind=@aqueue.Unbounded),
    headers: Ref(Map([])),
    token_refresh_at: Ref(None),
    pushes: @aqueue.Queue(kind=@aqueue.Unbounded),
    naming_pushes: @aqueue.Queue(kind=@aqueue.Unbounded),
    wake: @cond_var.Cond::Cond(),
    reset_target: Ref(None),
    closed: Ref(false),
    consecutive_failures: Ref(0),
    last_reconnect_error: Ref(""),
    tasks: Ref([]),
  }
}

///|
/// Whether `generation` still names the live link.
///
/// Used by the pump and the heartbeat so a task belonging to a link we already
/// abandoned cannot tear down its replacement.
fn Core::is_current(self : Core, generation : Int32) -> Bool {
  !self.closed.val && self.generation.val == generation
}

///|
/// Record that the link is gone and wake the supervisor.
///
/// Idempotent and generation-guarded: the pump, the heartbeat and a failed
/// request can all report the same drop, and a late report from an old link
/// must not disturb a newer one.
fn Core::mark_lost(self : Core, generation : Int32) -> Unit {
  if !self.is_current(generation) {
    return
  }
  // Release the link we are abandoning instead of only forgetting it. The old
  // pump is parked on a read that closing the socket does not wake, so it has
  // to be cancelled explicitly or it lingers (with its fd) until the peer
  // closes; `install` cannot do this later because `link` is None by then.
  match self.link.val {
    Some(link) if link.generation == generation => {
      self.link.val = None
      link.pump.cancel()
      link.channel.close()
    }
    _ => ()
  }
  self.wake.signal()
}

///|
/// The pump task's own exit report.
///
/// Identical to `mark_lost` except it does not cancel the pump — the pump is
/// the task calling this, and it has already returned from `read_pump`. Closing
/// the channel is still right: it releases the fd.
fn Core::mark_pump_exited(self : Core, generation : Int32) -> Unit {
  if !self.is_current(generation) {
    return
  }
  match self.link.val {
    Some(link) if link.generation == generation => {
      self.link.val = None
      link.channel.close()
    }
    _ => ()
  }
  self.wake.signal()
}

///|
/// Publish a freshly built link and retire the one it replaces.
///
/// Cancelling the old pump matters even though it is usually already dead: a
/// `ConnectResetRequest` replaces a *healthy* link, and its pump would otherwise
/// keep reading frames for a stream nobody will ever look at again.
async fn Core::install(self : Core, next : Link) -> Unit noraise {
  match self.link.val {
    Some(previous) => {
      // A `ConnectResetRequest` replaces a healthy link, so its reader has to
      // be stopped and its socket closed here rather than left to notice.
      previous.pump.cancel()
      previous.channel.close()
    }
    None => ()
  }
  self.generation.val = next.generation
  self.link.val = Some(next)
  // Do not fail a reconnect because nobody is waiting: the queue is unbounded,
  // and a signal with no reader is simply picked up by the recovery task when
  // it starts. Dropping this event would leave server-side state unreplayable.
  let _ = self.generation_events.put(next.generation) catch { _ => () }
  self.wake.broadcast()
}

///|
/// Block until a link is available, or fail once `timeout_ms` runs out.
///
/// A request that arrives mid-reconnect waits here instead of failing: the call
/// has not been sent yet, so nothing is being replayed and no write can be
/// applied twice. Once it is sent, a failure is final — see `request_payload`.
async fn Core::await_link(
  self : Core,
  timeout_ms : Int32,
) -> Link raise @types.NacosError {
  let deadline = @async.now() + timeout_ms.to_int64()
  let mut ready : Link? = self.link.val
  while ready is None && !self.closed.val {
    if @async.now() >= deadline {
      raise @types.NacosError::Transport(
        "no connection to the server and none could be re-established in " +
        timeout_ms.to_string() +
        "ms",
      )
    }
    // Cheap poll rather than a condition variable: a reconnect takes hundreds
    // of milliseconds at best, so 10ms of latency is invisible, and this cannot
    // deadlock on a signal that fired while nobody was waiting.
    @async.sleep(10)
    ready = self.link.val
  }
  if self.closed.val {
    raise @types.NacosError::Closed
  }
  match ready {
    Some(link) => link
    None =>
      raise @types.NacosError::Transport(
        "no connection to the server and none could be re-established in " +
        timeout_ms.to_string() +
        "ms",
      )
  }
}
