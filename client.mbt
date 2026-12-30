// The client facade.
//
// Two shape decisions are visible here and both leak from MoonBit's structured
// concurrency, so they are worth stating rather than hiding:
//
// - `connect` takes a **task group**. The connection needs a task reading frames
//   off the socket for as long as it lives, and MoonBit has no unstructured
//   spawn — the group is the only thing that can own that task. The consequence
//   is that a client must not outlive the group that created it.
// - `close` unblocks callers parked in `next_change` / `next_push` immediately
//   (the push queues are closed, so a waiting read raises `NacosError::Closed`
//   instead of sitting out its timeout), but it cannot unblock the frame reader
//   parked on the socket. See `Connection::close` and `docs/DESIGN.md` §9.1:
//   after closing, the enclosing `with_task_group` still waits for the server's
//   side to drop. Callers that need a prompt exit should not put the client
//   inside a group they must return from.

///|
/// Re-exported so callers can name the types the API uses without importing the
/// internal packages.
pub type ConfigKey = @types.ConfigKey

///|
pub type ConfigValue = @types.ConfigValue

///|
/// Re-exported for the naming side: a service is named by
/// `(serviceName, groupName, namespace)`, an instance by `ip:port`.
pub type ServiceKey = @types.ServiceKey

///|
pub type Instance = @types.Instance

///|
/// What a subscription delivered: the service, and its instances right now.
pub type ServiceChange = @types.ServiceChange

///|
/// One page of service names in a group, with the group's total count.
pub type ServiceList = @types.ServiceList

///|
/// A service's clusters and every instance, healthy or not.
pub type ServiceDetail = @types.ServiceDetail

///|
pub type NacosError = @types.NacosError

///|
/// A connected Nacos client.
///
/// Holds one gRPC connection; every config operation goes through it. Cheap to
/// copy (all fields are references) but there is exactly one connection behind
/// it, so create one per process or per namespace, not per call.
pub struct NacosClient {
  connection : @transport.Connection
  config : @config.ConfigService
  naming : @naming.NamingService
  /// Replay attempts that failed since `connect`. A link that is up but whose
  /// registrations cannot be restored is otherwise invisible to health checks.
  replay_failures : Ref[Int32]
  /// Why the last replay failed, or `""` while it succeeds.
  last_replay_error : Ref[String]
}

///|
/// How long to wait before retrying a failed replay after a reconnect.
///
/// A link is only published after a successful handshake, so the transport is
/// up when this fires; what can still fail is the replay itself (the server
/// ejecting a new link, a transient request error). Retrying is safe because
/// both replays are idempotent, and leaving a half-replayed state behind is
/// exactly the failure the review caught.
const REPLAY_RETRY_MS : Int32 = 1000

///|
/// How often the reconciliation task checks for state that missed its reconnect
/// event.
///
/// The generation event drives the fast path. This tick is the safety net for
/// the narrow race where an API call finishes on a link that a reconnect has
/// already replaced: the event was consumed before the new state was recorded,
/// so nothing else would ever replay it.
const RECONCILE_TICK_MS : Int32 = 250

///|
/// Replay server-side state on every reconnect, with no application traffic
/// required to trigger it.
///
/// This task exists because the lazy checks in `NamingService::restore` and
/// `ConfigService::restore_listeners` only run when somebody calls an API. A
/// process that registers a service and then serves traffic never calls the
/// naming API again, so after a reconnect its ephemeral instance would be gone
/// from every other process's discovery view while it kept running happily.
async fn recovery_loop(
  connection : @transport.Connection,
  config : @config.ConfigService,
  naming : @naming.NamingService,
  replay_failures : Ref[Int32],
  last_replay_error : Ref[String],
) -> Unit {
  while !connection.is_closed() {
    let event : Result[Int32, @types.NacosError] = Ok(
      connection.next_generation(),
    ) catch {
      err => Err(err)
    }
    match event {
      Err(_) => break
      Ok(_) => ()
    }
    // Registrations first, then subscriptions. Keep trying until both sides
    // agree with the new generation; a single attempt can fail while the link
    // is being torn down again.
    while !connection.is_closed() {
      let names : Result[Unit, @types.NacosError] = if naming.is_synced() {
        Ok(())
      } else {
        Ok(naming.replay_all()) catch {
          err => Err(err)
        }
      }
      let no_changed : Array[@types.ConfigKey] = []
      let configs : Result[Array[@types.ConfigKey], @types.NacosError] = if config.is_synced() {
        Ok(no_changed)
      } else {
        Ok(config.resubscribe_all()) catch {
          err => Err(err)
        }
      }
      match (names, configs) {
        (Ok(_), Ok(_)) =>
          // A reconnect may have happened while the replay was in flight; the
          // marker stays stale in that case, so only a still-synced pair is
          // done.
          if naming.is_synced() && config.is_synced() {
            break
          } else {
            @async.sleep(REPLAY_RETRY_MS)
          }
        _ => {
          replay_failures.val += 1
          last_replay_error.val = match names {
            Err(err) => err.to_string()
            Ok(_) =>
              match configs {
                Err(err) => err.to_string()
                Ok(_) => ""
              }
          }
          @async.sleep(REPLAY_RETRY_MS)
        }
      }
    }
  }
}

///|
/// Periodic reconciliation for state whose reconnect event was already processed
/// before the state existed. Idempotent and cheap on the steady path.
async fn reconcile_loop(
  connection : @transport.Connection,
  config : @config.ConfigService,
  naming : @naming.NamingService,
) -> Unit {
  while !connection.is_closed() {
    @async.sleep(RECONCILE_TICK_MS)
    if connection.is_closed() {
      break
    }
    if !naming.is_synced() {
      let _ = naming.restore()
    }
    if !config.is_synced() {
      let _ = config.restore_listeners()
    }
  }
}

///|
/// Connect and complete the Nacos handshake.
///
/// `server_addr` is one **HTTP** address as you would type it in a browser —
/// `127.0.0.1:8848` — or several separated by commas for a cluster. The gRPC
/// port is derived by adding 1000; passing a gRPC port here would make the
/// client dial the wrong one.
///
/// With several addresses the client connects to the first that answers and
/// moves to the next on each reconnect, so a node that stays down is skipped
/// rather than hammered.
///
/// `namespace_id` selects the namespace for both services and configs. Leaving
/// it empty uses Nacos' defaults: `public` for naming and `""` (the same public
/// namespace) for config — the server spells the default differently in the two
/// halves.
///
/// `username`/`password` are optional because Nacos commonly runs with auth
/// disabled. When given, they are exchanged over the HTTP login endpoint for a
/// token, and that token is attached to every gRPC request — including after a
/// reconnect, where it is fetched again because the old one may have expired.
/// A rejected login is an error rather than a silent downgrade to anonymous: on
/// a server that requires auth, an anonymous connection would succeed at the
/// handshake and then fail every read.
pub async fn[G] NacosClient::connect(
  group : @async.TaskGroup[G],
  server_addr~ : String,
  username? : String,
  password? : String,
  namespace_id? : String,
) -> NacosClient raise @types.NacosError {
  let servers : Array[@types.ServerAddr] = []
  for item in server_addr.split(",") {
    let text = item.trim().to_owned()
    if text != "" {
      servers.push(@types.ServerAddr::parse(text))
    }
  }
  if servers.is_empty() {
    raise @types.NacosError::Transport("empty server address")
  }
  let mut options = @types.NacosOptions::new(servers)
  match namespace_id {
    Some(ns) => options = options.with_namespace(ns)
    None => ()
  }
  match (username, password) {
    (Some(user), Some(secret)) => options = options.with_auth(user, secret)
    (None, None) => ()
    _ =>
      raise @types.NacosError::Auth(
        "username and password must be given together",
      )
  }
  // Login happens inside the transport, not here: the token has to be renewed
  // on every reconnect, and only the transport knows when that is.
  let connection = @transport.Connection::connect(options, group)
  let config = @config.ConfigService::new(
    connection,
    options.namespace_id,
    options.request_timeout_ms,
  )
  let naming = @naming.NamingService::new(
    connection,
    options.namespace_id,
    options.request_timeout_ms,
  )
  // Dedicated recovery task: lazy restore is a backstop for callers that touch
  // the API after a reconnect, not a substitute for restoring state on the
  // reconnect itself. `close()` closes the generation queue, so this task
  // exits even if the client is idle at shutdown.
  let replay_failures = Ref(0)
  let last_replay_error = Ref("")
  let _ = group.spawn(
    () => {
      recovery_loop(
        connection, config, naming, replay_failures, last_replay_error,
      )
    },
    no_wait=true,
  )
  // The dispatcher owns the config push stream: it feeds `next_change` and
  // invokes callback listeners, so both styles share one reader.
  let _ = group.spawn(() => config.run_dispatcher(), no_wait=true)
  // Safety net for a state mutation that finished on a link already replaced by
  // a reconnect: its generation event was consumed before the mutation landed.
  let _ = group.spawn(
    () => reconcile_loop(connection, config, naming),
    no_wait=true,
  )
  { connection, config, naming, replay_failures, last_replay_error, }
}

///|
/// The config-centre operations on this connection.
pub fn NacosClient::config(self : NacosClient) -> ConfigClient {
  { inner: self.config, }
}

///|
/// The service-discovery operations on this connection.
///
/// Shares the connection with `config`, so one client serves both halves of the
/// API — which is what an application needs and what Nacos itself expects: two
/// connections would mean two sets of registrations to keep in step.
pub fn NacosClient::naming(self : NacosClient) -> NamingClient {
  { inner: self.naming, }
}

///|
/// The server this client is talking to right now, for logs.
///
/// Empty while a reconnect is in progress. In a cluster this is the only way to
/// see which node the failover landed on.
pub fn NacosClient::server_addr(self : NacosClient) -> String {
  self.connection.current_server()
}

///|
/// Whether a connection is established at this instant.
///
/// `false` does not mean the client is broken: it reconnects on its own, and
/// requests made while disconnected wait for the link to come back rather than
/// failing immediately. Useful for health endpoints.
pub fn NacosClient::is_connected(self : NacosClient) -> Bool {
  self.connection.is_connected()
}

///|
/// How many times this client has connected. Rises on every reconnect.
pub fn NacosClient::generation(self : NacosClient) -> Int32 {
  self.connection.generation()
}

///|
/// Consecutive failed reconnect attempts; 0 while connected.
///
/// Pair this with `last_reconnect_error` for a health endpoint: a client that
/// failed once and recovered is healthy, one that has failed forty times is not,
/// and `is_connected` cannot tell them apart while both are down.
pub fn NacosClient::consecutive_failures(self : NacosClient) -> Int32 {
  self.connection.consecutive_failures()
}

///|
/// The reason the last reconnect attempt failed, or `""` if none has.
pub fn NacosClient::last_reconnect_error(self : NacosClient) -> String {
  self.connection.last_reconnect_error()
}

///|
/// Failed replay attempts since `connect`, including retries.
///
/// `consecutive_failures` only sees the transport; it stays at zero when the
/// link is alive but the server rejected a re-registration. A nonzero value
/// here means discovery state may be missing even though the client is up.
pub fn NacosClient::replay_failures(self : NacosClient) -> Int32 {
  self.replay_failures.val
}

///|
/// The reason the last replay failed, or `""` if none has.
pub fn NacosClient::last_replay_error(self : NacosClient) -> String {
  self.last_replay_error.val
}

///|
/// Whether `close` has been called.
pub fn NacosClient::is_closed(self : NacosClient) -> Bool {
  self.connection.is_closed()
}

///|
/// Stop accepting work and release the socket. Idempotent.
///
/// Subscriptions are **not** restored by a later `connect` — they live on the
/// connection and die with it.
pub fn NacosClient::close(self : NacosClient) -> Unit {
  self.connection.close()
  self.config.shutdown()
}

///|
/// Config-centre calls, bound to the connection the client opened.
pub struct ConfigClient {
  inner : @config.ConfigService
}

///|
/// Read a config.
///
/// `None` means the server answered and the config is not there — a normal
/// state, not an error, and the right cue to fall back to built-in defaults.
/// A network failure with a previously-read value raises instead of returning
/// `None`, so "unreachable" cannot be mistaken for "empty".
///
/// `tenant` defaults to the client's namespace when the key leaves it empty.
pub async fn ConfigClient::get_config(
  self : ConfigClient,
  key : @types.ConfigKey,
) -> @types.ConfigValue? raise @types.NacosError {
  self.inner.get_config(key)
}

///|
/// Write a config, overwriting whatever is there.
pub async fn ConfigClient::publish_config(
  self : ConfigClient,
  key : @types.ConfigKey,
  content : String,
) -> Bool raise @types.NacosError {
  self.inner.publish_config(key, content, "")
}

///|
/// Write a config only if its current md5 matches `expected_md5`.
///
/// Pass the md5 from a previous `get_config`. This is the read-modify-write arm:
/// if someone else changed the config in between, the write is rejected with an
/// error rather than silently discarding their change.
///
/// There is no create-if-absent counterpart. Nacos compares the digest only when
/// it is non-blank, so it cannot express "must not exist"; emulating that needs a
/// read followed by a CAS and is not atomic.
pub async fn ConfigClient::publish_config_cas(
  self : ConfigClient,
  key : @types.ConfigKey,
  content : String,
  expected_md5 : String,
) -> Bool raise @types.NacosError {
  self.inner.publish_config(key, content, expected_md5)
}

///|
/// Delete a config. Deleting an absent config succeeds, so this is idempotent.
pub async fn ConfigClient::remove_config(
  self : ConfigClient,
  key : @types.ConfigKey,
) -> Bool raise @types.NacosError {
  self.inner.remove_config(key)
}

///|
/// Start watching a config.
///
/// The returned keys already differ from what the client holds — on a first
/// subscribe that is the key itself, and it is how the caller gets an initial
/// value. **Read every returned key.** A subscriber that ignores this list will
/// not see anything until the config changes.
///
/// Listening is server-side state tied to this connection: it ends when the
/// connection does.
pub async fn ConfigClient::subscribe(
  self : ConfigClient,
  key : @types.ConfigKey,
) -> Array[@types.ConfigKey] raise @types.NacosError {
  self.inner.subscribe(key)
}

///|
/// Stop watching a config.
pub async fn ConfigClient::unsubscribe(
  self : ConfigClient,
  key : @types.ConfigKey,
) -> Bool raise @types.NacosError {
  self.inner.unsubscribe(key)
}

///|
/// Re-exported so callers can spell the callback type.
pub using @config {type ConfigListener}

///|
/// Watch a config with a callback instead of a `next_change` loop.
///
/// The callback receives the key and the value **after** the change: `None`
/// means the key was deleted. The current value, when there is one, is handed
/// to the callback once before this returns, so a service that starts after its
/// config exists does not wait for the next edit.
///
/// One callback per key: adding another replaces the first (and the server-side
/// subscription is idempotent, so the callback fires once per change). Removing
/// a callback also unsubscribes the key.
///
/// The callback runs on the client's dispatcher task, synchronously — keep it
/// short and do not call back into this client from inside it (a re-read would
/// wait for the callback to return). Hand longer work to your own task.
///
/// `add_listener` and `next_change` may be used at the same time: every change
/// still reaches `next_change`, and `next_change` also reports changes the
/// client caught up on after a reconnect.
pub async fn ConfigClient::add_listener(
  self : ConfigClient,
  key : @types.ConfigKey,
  listener : @config.ConfigListener,
) -> Unit raise @types.NacosError {
  self.inner.add_listener(key, listener)
}

///|
/// Detach the callback for a key and stop watching it.
///
/// Returns `false` when the key had no callback. Use `unsubscribe` / `subscribe`
/// for keys you only poll with `next_change`.
pub async fn ConfigClient::remove_listener(
  self : ConfigClient,
  key : @types.ConfigKey,
) -> Bool raise @types.NacosError {
  self.inner.remove_listener(key)
}

///|
/// How many configs currently have a callback attached.
pub fn ConfigClient::listener_count(self : ConfigClient) -> Int32 {
  self.inner.listener_count()
}

///|
/// The next config change, or `None` when nothing arrives within `timeout_ms`.
///
/// The notification carries only the key, never the new content: read the config
/// again before using it. Only one caller may be waiting here at a time — they
/// would share the single push stream and each would take half the events.
pub async fn ConfigClient::next_change(
  self : ConfigClient,
  timeout_ms : Int32,
) -> @types.ConfigKey? raise @types.NacosError {
  self.inner.next_change(timeout_ms)
}

///|
/// Re-register every subscription after a reconnect.
///
/// Returns the keys that changed while the client was disconnected — the only
/// changes it can have missed, and therefore the ones it must re-read.
pub async fn ConfigClient::resubscribe_all(
  self : ConfigClient,
) -> Array[@types.ConfigKey] raise @types.NacosError {
  self.inner.resubscribe_all()
}

///|
/// How many configs are currently watched.
pub fn ConfigClient::subscription_count(self : ConfigClient) -> Int32 {
  self.inner.subscription_count()
}

///|
/// How many values the offline snapshot is holding.
pub fn ConfigClient::snapshot_size(self : ConfigClient) -> Int32 {
  self.inner.snapshot_size()
}

///|
/// Persist the offline snapshot to `dir`, one JSON file per config.
///
/// Call this after a successful read — the moment the value is known real.
/// The point is surviving a restart: the next process calls `load_snapshot`
/// at boot and `get_config` keeps answering "the last value the server
/// confirmed" even while the server is unreachable. Raises `Snapshot` on a
/// local filesystem fault (bad path, no permission); a partially written
/// batch still leaves the files that did land on disk valid.
pub async fn ConfigClient::save_snapshot(
  self : ConfigClient,
  dir : String,
) -> Int32 raise @types.NacosError {
  self.inner.save_snapshot(dir)
}

///|
/// Restore a snapshot saved by `save_snapshot` into the in-memory cache.
///
/// Returns the number of entries restored. Torn or unreadable files are
/// skipped — a crash mid-write costs one stale value, not the whole snapshot.
/// What is restored is exactly what a previous process was told by the server;
/// the next successful read overwrites it, and until then `get_config` falls
/// back to it only when the network fails. Call it once at startup, before
/// serving traffic.
pub async fn ConfigClient::load_snapshot(
  self : ConfigClient,
  dir : String,
) -> Int32 raise @types.NacosError {
  self.inner.load_snapshot(dir)
}

///|
/// Service-discovery calls, bound to the connection the client opened.
///
/// Two of these are stateful on the server and die with the connection:
/// registrations (an ephemeral instance is removed when the link drops) and
/// subscriptions. Both are replayed automatically after a reconnect — the caller
/// does not have to notice that it happened.
pub struct NamingClient {
  inner : @naming.NamingService
}

///|
/// Register an instance of a service.
///
/// The instance is ephemeral by default, which is what most callers want: the
/// server removes it when this connection goes away, so a crashed process does
/// not leave a dead address in discovery. Use
/// `Instance::with_ephemeral(instance, false)` to register a persistent one:
/// it is stored by the server independently of this connection, needs no
/// heartbeat, survives disconnects and is not replayed after a reconnect.
///
/// Registering the same `ip:port` again updates it rather than adding a second
/// entry.
pub async fn NamingClient::register_instance(
  self : NamingClient,
  key : @types.ServiceKey,
  instance : @types.Instance,
) -> Bool raise @types.NacosError {
  self.inner.register_instance(key, instance)
}

///|
/// Remove an instance. Deregistering something that is not registered succeeds,
/// so this is idempotent.
pub async fn NamingClient::deregister_instance(
  self : NamingClient,
  key : @types.ServiceKey,
  instance : @types.Instance,
) -> Bool raise @types.NacosError {
  self.inner.deregister_instance(key, instance)
}

///|
/// Every instance registered for a service, in every cluster.
///
/// An empty array means "nothing is registered", which is a normal answer for a
/// service that has not started yet — not an error.
pub async fn NamingClient::get_all_instances(
  self : NamingClient,
  key : @types.ServiceKey,
) -> Array[@types.Instance] raise @types.NacosError {
  self.inner.get_all_instances(key, "", false)
}

///|
/// The same query with a cluster filter and a health filter.
///
/// `clusters` is a comma-separated list; `""` means every cluster. `healthy_only`
/// asks the server to drop instances that are failing their checks, which for an
/// ephemeral instance means it stopped sending heartbeats.
pub async fn NamingClient::get_all_instances_in(
  self : NamingClient,
  key : @types.ServiceKey,
  clusters : String,
  healthy_only : Bool,
) -> Array[@types.Instance] raise @types.NacosError {
  self.inner.get_all_instances(key, clusters, healthy_only)
}

///|
/// One page of service names in a group.
///
/// `group_name == ""` means `DEFAULT_GROUP`, the same default `ServiceKey::new`
/// uses. `page_no` is 1-based; `total_count` is the number of services in the
/// whole group, not the length of `names`.
///
/// A stateless query: no state is remembered and nothing is replayed after a
/// reconnect.
pub async fn NamingClient::list_services(
  self : NamingClient,
  group_name : String,
  page_no : Int32,
  page_size : Int32,
) -> @types.ServiceList raise @types.NacosError {
  self.inner.list_services(group_name, page_no, page_size)
}

///|
/// One service's clusters and every instance, healthy or not.
///
/// `healthy_count` / `instance_count` on the result answer "how many of them
/// are healthy" without another query. A service with nothing registered comes
/// back with zero instances rather than an error.
pub async fn NamingClient::get_service_detail(
  self : NamingClient,
  key : @types.ServiceKey,
) -> @types.ServiceDetail raise @types.NacosError {
  self.inner.get_service_detail(key)
}

///|
/// The instances that may take traffic right now, across every cluster.
///
/// Applies `healthy && enabled && weight > 0` locally: a server answering
/// `healthyOnly=true` still returns disabled and zero-weight instances, because
/// "healthy" is about health checks, not about routing. An empty array is a
/// normal state during a deploy, not an error.
pub async fn NamingClient::select_instances(
  self : NamingClient,
  key : @types.ServiceKey,
) -> Array[@types.Instance] raise @types.NacosError {
  self.inner.select_instances(key, "")
}

///|
/// The selectable instances, limited to some clusters.
pub async fn NamingClient::select_instances_in(
  self : NamingClient,
  key : @types.ServiceKey,
  clusters : String,
) -> Array[@types.Instance] raise @types.NacosError {
  self.inner.select_instances(key, clusters)
}

///|
/// Pick one instance to call, by weight, across every cluster.
///
/// `None` means nothing is selectable — normal during a deploy and the caller's
/// cue to fall back rather than to raise. The roll comes from the clock, so two
/// processes do not pick in lockstep.
pub async fn NamingClient::select_one(
  self : NamingClient,
  key : @types.ServiceKey,
) -> @types.Instance? raise @types.NacosError {
  self.inner.select_one(key, "")
}

///|
/// Pick one instance by weight, limited to some clusters.
pub async fn NamingClient::select_one_in(
  self : NamingClient,
  key : @types.ServiceKey,
  clusters : String,
) -> @types.Instance? raise @types.NacosError {
  self.inner.select_one(key, clusters)
}

///|
/// Watch a service and return the instances it has right now.
///
/// **Read the returned array.** It is the subscriber's initial value; a service
/// that never changes again would otherwise look empty until something happens.
///
/// After this, `next_instance_change` delivers the current instance list each
/// time the server sees a change.
pub async fn NamingClient::subscribe(
  self : NamingClient,
  key : @types.ServiceKey,
) -> Array[@types.Instance] raise @types.NacosError {
  self.inner.subscribe(key, "")
}

///|
/// Watch a service, limited to some clusters.
pub async fn NamingClient::subscribe_clusters(
  self : NamingClient,
  key : @types.ServiceKey,
  clusters : String,
) -> Array[@types.Instance] raise @types.NacosError {
  self.inner.subscribe(key, clusters)
}

///|
/// Stop watching a service.
pub async fn NamingClient::unsubscribe(
  self : NamingClient,
  key : @types.ServiceKey,
) -> Bool raise @types.NacosError {
  self.inner.unsubscribe(key)
}

///|
/// The next instance change, or `None` when nothing arrives within `timeout_ms`.
///
/// Unlike a config notification, this carries the whole instance list — there is
/// nothing to re-read. The list is the current state, not a delta.
///
/// Only one caller may wait here at a time: the push stream is single-consumer.
pub async fn NamingClient::next_instance_change(
  self : NamingClient,
  timeout_ms : Int32,
) -> @naming.ServiceChange? raise @types.NacosError {
  self.inner.next_change(timeout_ms)
}

///|
/// Replay every registration and subscription now, raising on failure.
///
/// Normally unnecessary — each operation does it when it notices a reconnect —
/// but a caller that wants the replay to happen (and to fail loudly) before
/// serving traffic can ask for it.
pub async fn NamingClient::replay_all(
  self : NamingClient,
) -> Unit raise @types.NacosError {
  self.inner.replay_all()
}

///|
/// How many services are currently watched.
pub fn NamingClient::subscription_count(self : NamingClient) -> Int32 {
  self.inner.subscription_count()
}

///|
/// How many instances this client has registered and will re-register.
pub fn NamingClient::registration_count(self : NamingClient) -> Int32 {
  self.inner.registration_count()
}
