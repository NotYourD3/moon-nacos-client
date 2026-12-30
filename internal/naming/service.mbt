// Registration, queries and subscriptions against the naming service.
//
// The three operations look symmetric but are not, and the difference decides
// what happens after a reconnect:
//
// - **Query** is stateless. Nothing to replay.
// - **Register** is state on the server, and its lifetime depends on the
//   instance. An ephemeral instance is owned by this connection: the server
//   drops it when the link dies, so after a reconnect the client must register
//   it again — and forgetting to is the failure nobody notices, because the
//   process is up and answering requests while discovery has never heard of it.
//   A persistent instance (`ephemeral = false`) goes to the server's persistent
//   store through `PersistentInstanceRequest`, survives disconnects and is not
//   replayed.
// - **Subscribe** is also per connection. The server stops pushing the moment
//   the socket closes, so a subscriber that does not re-subscribe goes silently
//   deaf rather than erroring.
//
// The replays live in `restore`, which every operation runs first. It is a
// generation comparison, so on the steady path it costs nothing.

///|
/// The naming operations bound to one live connection.
pub struct NamingService {
  connection : @transport.Connection
  /// Applied to keys that leave `namespace` empty, so a caller that configured
  /// its namespace once does not repeat it per call.
  namespace_id : String
  request_timeout_ms : Int32
  registry : NamingRegistry
  /// Last non-empty instance list per service, for the empty-push guard.
  ///
  /// Keyed by the full tuple, not by `ServiceKey::to_string`: that prints
  /// `group@@service` and drops the namespace, so two namespaces would share an
  /// entry and one could protect the other's view.
  views : Map[String, Array[@types.Instance]]
  /// The connection generation whose server-side state this client believes it
  /// has replayed. Compared against `Connection::generation` to notice a
  /// reconnect.
  synced_generation : Ref[Int32]
}

///|
/// What a subscription delivered is defined in `types` (as `@types.ServiceChange`),
/// so that callers outside this module can read its fields; this alias keeps the
/// rest of the package readable.
pub type ServiceChange = @types.ServiceChange

///|
/// Resolve the namespace used on the wire. Naming defaults to `public`, unlike
/// config where the public namespace is `""`; sending `""` here would put the
/// service in a namespace the console, HTTP API and other Nacos clients never
/// look at.
fn resolve_namespace(namespace_id : String) -> String {
  if namespace_id == "" {
    @types.default_naming_namespace
  } else {
    namespace_id
  }
}

///|
pub fn NamingService::new(
  connection : @transport.Connection,
  namespace_id : String,
  request_timeout_ms : Int32,
) -> NamingService {
  {
    connection,
    namespace_id: resolve_namespace(namespace_id),
    request_timeout_ms,
    registry: NamingRegistry::new(),
    views: Map([]),
    // `-1` is not a generation any connection has, so the first operation on a
    // client that already has recorded state replays it.
    synced_generation: Ref(-1),
  }
}

///|
/// Fall back to the connection's namespace when the key does not name one.
fn resolve_service(
  key : @types.ServiceKey,
  namespace_id : String,
) -> @types.ServiceKey {
  if key.namespace_id == "" && namespace_id != "" {
    key.with_namespace(namespace_id)
  } else {
    key
  }
}

///|
/// The map key for a service's cached view. Includes the namespace, which
/// `ServiceKey::to_string` does not.
fn view_key_of(key : @types.ServiceKey) -> String {
  key.namespace_id + "@@" + key.group_name + "@@" + key.service_name
}

///|
fn NamingService::resolve(
  self : NamingService,
  key : @types.ServiceKey,
) -> @types.ServiceKey {
  resolve_service(key, self.namespace_id)
}

///|
/// Register an instance and remember it for replay.
///
/// Registering the same endpoint twice is an update, not a duplicate: the server
/// keys ephemeral registrations by `ip:port` within a service.
///
/// An **ephemeral** instance is owned by this connection. If the process exits
/// without deregistering, the server removes the instance once the connection
/// times out; there is nothing to clean up on the client side.
///
/// A **persistent** instance (`ephemeral = false`) is sent as a
/// `PersistentInstanceRequest` and stored by the server independently of this
/// connection: it stays registered after the client disconnects or restarts and
/// needs no client heartbeat. It is kept in the local record for counting and
/// deregistration, but not replayed after a reconnect — the server never lost
/// it. Persistent instances are still subject to the server's own health checks
/// when configured.
pub async fn NamingService::register_instance(
  self : NamingService,
  key : @types.ServiceKey,
  instance : @types.Instance,
) -> Bool raise @types.NacosError {
  let restored = self.restore()
  let resolved = self.resolve(key)
  let generation = self.connection.generation()
  self.send_instance(resolved, @protocol.REGISTER_INSTANCE, instance)
  self.registry.add_registration(resolved, instance)
  // Claim the generation only if the earlier state was fully replayed and the
  // link did not change while this registration was in flight. A registration
  // sent on a link that is already replaced would otherwise be recorded as
  // synced even though the new server never heard of it. The `else` also covers
  // a concurrent restore that advanced the marker before this registration was
  // remembered locally.
  if restored && self.connection.generation() == generation {
    self.synced_generation.val = generation
  } else {
    self.synced_generation.val = -1
  }
  true
}

///|
/// Remove an instance.
///
/// Deregistering an endpoint that is not registered is accepted by the server,
/// so this is idempotent and safe to retry. The local record is dropped only
/// after the server accepted, so a failed call leaves the two sides agreeing
/// that the instance is still ours.
pub async fn NamingService::deregister_instance(
  self : NamingService,
  key : @types.ServiceKey,
  instance : @types.Instance,
) -> Bool raise @types.NacosError {
  let _ = self.restore()
  let resolved = self.resolve(key)
  let generation = self.connection.generation()
  self.send_instance(resolved, @protocol.DEREGISTER_INSTANCE, instance)
  let _ = self.registry.remove_registration(resolved, instance)
  if self.connection.generation() != generation {
    // A reconnect landed while the deregistration was in flight. The new link
    // may have replayed the (still registered locally at that moment) instance
    // before it was removed here, so remove it there as well. Idempotent on
    // the server; an error propagates so the caller can retry.
    self.send_instance(resolved, @protocol.DEREGISTER_INSTANCE, instance)
  }
  true
}

///|
/// Every instance the server knows for a service.
///
/// An empty array is a normal answer — a service with nothing registered, or
/// nothing *healthy* when `healthy_only` is set. It is not an error, and a
/// caller that treats "no instances" as a failure will fail on every cold start.
///
/// Results include both ephemeral and persistent instances, and both enabled and
/// disabled ones unless `healthy_only` filters them: the server's definition of
/// healthy is "passing its health checks", which for ephemeral instances means
/// "has not stopped sending heartbeats".
pub async fn NamingService::get_all_instances(
  self : NamingService,
  key : @types.ServiceKey,
  clusters : String,
  healthy_only : Bool,
) -> Array[@types.Instance] raise @types.NacosError {
  let resolved = self.resolve(key)
  let body = @protocol.service_query_body(
    @transport.next_request_id(),
    resolved,
    clusters,
    healthy_only,
  )
  let payload = self.connection.request_payload(
    "ServiceQueryRequest",
    body,
    self.request_timeout_ms,
  )
  let text = payload.json_text()
  let meta = @protocol.parse_response_meta(text)
  match meta.to_error() {
    Some(err) => raise err
    None => ()
  }
  @protocol.parse_query_service_response(text)
}

///|
/// One page of service names in a group.
///
/// `group_name == ""` lists the default group (`DEFAULT_GROUP`) — the same
/// default `ServiceKey::new` uses. The server matches the group exactly, so an
/// empty group has to be normalised here; sending `""` verbatim would ask for a
/// group that never exists and answer an empty page.
///
/// `page_no` is **1-based** and `page_size` is the page length. The returned
/// `total_count` is the number of services in the whole group, so the caller
/// can tell "last page" from "no such group" without guessing.
///
/// Listing is a stateless query: it does not touch registration or subscription
/// state and has nothing to replay after a reconnect.
pub async fn NamingService::list_services(
  self : NamingService,
  group_name : String,
  page_no : Int32,
  page_size : Int32,
) -> @types.ServiceList raise @types.NacosError {
  let group = if group_name == "" {
    @types.default_group_name
  } else {
    group_name
  }
  let body = @protocol.service_list_body(
    @transport.next_request_id(),
    self.namespace_id,
    group,
    page_no,
    page_size,
  )
  let payload = self.connection.request_payload(
    "ServiceListRequest",
    body,
    self.request_timeout_ms,
  )
  let text = payload.json_text()
  let meta = @protocol.parse_response_meta(text)
  match meta.to_error() {
    Some(err) => raise err
    None => ()
  }
  @protocol.parse_service_list_response(text)
}

///|
/// One service as the server describes it: its clusters and every instance,
/// healthy or not.
///
/// Unlike `get_all_instances`, which returns only the hosts, this keeps the
/// server's cluster label and the instance states so a caller can report "6 of
/// 7 healthy in cluster A" without issuing a second query. `healthy_only` is
/// deliberately false: a detail that hid unhealthy instances would make a
/// failing node look like it never existed.
///
/// A service with nothing registered is a successful answer with zero
/// instances, not an error.
pub async fn NamingService::get_service_detail(
  self : NamingService,
  key : @types.ServiceKey,
) -> @types.ServiceDetail raise @types.NacosError {
  let resolved = self.resolve(key)
  let body = @protocol.service_query_body(
    @transport.next_request_id(),
    resolved,
    "",
    false,
  )
  let payload = self.connection.request_payload(
    "ServiceQueryRequest",
    body,
    self.request_timeout_ms,
  )
  let text = payload.json_text()
  let meta = @protocol.parse_response_meta(text)
  match meta.to_error() {
    Some(err) => raise err
    None => ()
  }
  @protocol.parse_service_detail_response(text, resolved)
}

///|
/// Watch a service.
///
/// Returns the instances the server has right now, which is how a subscriber
/// gets its *initial* value: a service that never changes again would otherwise
/// look empty forever.
///
/// The subscription is server-side state on this connection and must be
/// re-registered after a reconnect — `restore` does that before every operation.
pub async fn NamingService::subscribe(
  self : NamingService,
  key : @types.ServiceKey,
  clusters : String,
) -> Array[@types.Instance] raise @types.NacosError {
  let restored = self.restore()
  let resolved = self.resolve(key)
  let generation = self.connection.generation()
  // Send first, then remember: a failed subscribe must not leave a registry
  // entry that silently re-subscribes on the next reconnect.
  let instances = self.send_subscribe(resolved, clusters, true)
  let _ = self.registry.subscribe(resolved, clusters)
  self.views[view_key_of(resolved)] = instances
  if restored && self.connection.generation() == generation {
    self.synced_generation.val = generation
  } else {
    self.synced_generation.val = -1
  }
  instances
}

///|
/// Stop watching a service.
pub async fn NamingService::unsubscribe(
  self : NamingService,
  key : @types.ServiceKey,
) -> Bool raise @types.NacosError {
  let resolved = self.resolve(key)
  if !self.registry.is_subscribed(resolved) {
    return true
  }
  let clusters = self.registry.clusters_of(resolved)
  let generation = self.connection.generation()
  let _ = self.send_subscribe(resolved, clusters, false)
  let _ = self.registry.unsubscribe(resolved)
  let _ = self.views.remove(view_key_of(resolved))
  if self.connection.generation() != generation {
    // Best effort on the replacement link: a concurrent replay may have
    // re-added this subscription before it was removed locally. A leftover
    // server-side subscription only costs ignored pushes, so a failure here is
    // not worth failing an unsubscribe that already succeeded.
    let _ = self.send_subscribe(resolved, clusters, false) catch { _ => [] }
  }
  true
}

///|
/// Replay every registration and subscription against the current connection,
/// if the connection has been rebuilt since the last replay.
///
/// Runs automatically before each operation. A failure is swallowed here and the
/// generation stays stale, so the next operation simply tries again — this is a
/// background repair the caller never asked for, and it should not turn into an
/// error on an operation that would otherwise have succeeded.
///
/// Use `replay_all` when the failure itself is what matters.
///
/// Returns whether the server-side state is known to match the live
/// connection after this call.
pub async fn NamingService::restore(self : NamingService) -> Bool noraise {
  let generation = self.connection.generation()
  if generation == self.synced_generation.val {
    return true
  }
  if self.registry.replayable_registrations().length() == 0 &&
    self.registry.subscription_count() == 0 {
    self.synced_generation.val = generation
    return true
  }
  // Failure — and cancellation — leave the generation stale, so the next
  // operation tries again. Both replays are idempotent on the server, so a
  // half-finished attempt is not a state anyone has to clean up.
  let outcome : Result[Unit, @types.NacosError] = Ok(self.replay()) catch {
    err => Err(err)
  }
  match outcome {
    Ok(_) => self.is_synced()
    Err(_) => false
  }
}

///|
/// Whether every registration and subscription is known to be live on the
/// current connection.
pub fn NamingService::is_synced(self : NamingService) -> Bool {
  self.synced_generation.val == self.connection.generation()
}

///|
/// Send every registration and subscription in one pass, raising on failure.
///
/// Exposed so a caller can force the replay at a moment of its own choosing —
/// from a health check rather than lazily on the next operation — and find out
/// whether it actually happened.
pub async fn NamingService::replay_all(
  self : NamingService,
) -> Unit raise @types.NacosError {
  self.replay()
}

///|
/// The replay both entry points share.
async fn NamingService::replay(
  self : NamingService,
) -> Unit raise @types.NacosError {
  let generation = self.connection.generation()
  // Ephemeral registrations first: a service others watch should reappear
  // before this client acts on what it watches. The order also makes a
  // self-registered, self-watching client consistent — it is already in its
  // own instance list by the time the first push arrives. Persistent
  // registrations are skipped: the server never dropped them.
  for registration in self.registry.replayable_registrations() {
    self.send_instance(
      registration.key,
      @protocol.REGISTER_INSTANCE,
      registration.instance,
    )
  }
  for subscription in self.registry.subscriptions() {
    let instances = self.send_subscribe(
      subscription.key,
      subscription.clusters,
      true,
    )
    // A re-subscribe answers with the list the server has *now*. Use it: the
    // server dropped every ephemeral instance while we were disconnected, so
    // the pre-outage view is stale, and the empty-push guard would otherwise
    // keep handing out addresses that no longer exist. An empty answer must be
    // stored too — that is how the view learns a service has no live instances.
    self.views[view_key_of(subscription.key)] = instances
  }
  // A reconnect during the replay means part of it may have landed on the dead
  // link. Leave the marker stale so the recovery/reconcile path replays again.
  if self.connection.generation() == generation {
    self.synced_generation.val = generation
  }
}

///|
/// Send one `InstanceRequest` and check the reply.
async fn NamingService::send_instance(
  self : NamingService,
  key : @types.ServiceKey,
  type_name : String,
  instance : @types.Instance,
) -> Unit raise @types.NacosError {
  let body = @protocol.instance_request_body(
    @transport.next_request_id(),
    key,
    type_name,
    instance,
  )
  // The payload class follows `ephemeral`: the gRPC server routes
  // `InstanceRequest` to the connection-owned store and
  // `PersistentInstanceRequest` to the persistent one. The body is the same for
  // both. Sending the wrong class produces a successful reply for the wrong
  // lifetime, which is why the choice belongs here and not at the call site.
  let meta = self.connection.request(
    @protocol.instance_request_type(instance),
    body,
    self.request_timeout_ms,
  )
  match meta.to_error() {
    Some(err) => raise err
    None => ()
  }
}

///|
/// Send one `SubscribeServiceRequest` and return the instances it carries.
async fn NamingService::send_subscribe(
  self : NamingService,
  key : @types.ServiceKey,
  clusters : String,
  subscribe : Bool,
) -> Array[@types.Instance] raise @types.NacosError {
  let body = @protocol.subscribe_service_body(
    @transport.next_request_id(),
    key,
    clusters,
    subscribe,
  )
  // The reply body matters: on `subscribe = true` it carries the current
  // instance list, which is the subscriber's initial value.
  let payload = self.connection.request_payload(
    "SubscribeServiceRequest",
    body,
    self.request_timeout_ms,
  )
  let text = payload.json_text()
  let meta = @protocol.parse_response_meta(text)
  match meta.to_error() {
    Some(err) => raise err
    None => ()
  }
  if subscribe {
    @protocol.parse_subscribe_service_response(text)
  } else {
    []
  }
}

///|
/// Decide what an empty push means, given the result of re-checking the service
/// and the last known view.
///
/// - A non-empty re-check means the push was transient noise: keep the fresh
///   list and mark it ignored.
/// - A failed re-check must **not** be read as "the service is empty". Fall
///   back to the last good view when there is one; an outage of the check is
///   not an outage of the service.
/// - Only a successful empty answer clears the view.
fn resolve_empty_push(
  refreshed : Array[@types.Instance]?,
  last_view : Array[@types.Instance]?,
) -> (Array[@types.Instance], Bool) {
  match refreshed {
    Some(instances) =>
      if instances.length() > 0 {
        (instances, true)
      } else {
        ([], false)
      }
    None =>
      match last_view {
        Some(view) => if view.length() > 0 { (view, true) } else { ([], false) }
        None => ([], false)
      }
  }
}

///|
/// The next instance change, or `None` when nothing arrives in time.
///
/// Three things fold into `None`: the timeout, a push for a service this client
/// is not watching (possible when a connection is shared), and a push that does
/// not name its service. All three mean "nothing for you to do", and callers
/// loop on this.
///
/// **One reader at a time.** The push stream is single-consumer: two callers
/// waiting here would each get half the events.
pub async fn NamingService::next_change(
  self : NamingService,
  timeout_ms : Int32,
) -> ServiceChange? raise @types.NacosError {
  let _ = self.restore()
  let pushed = self.connection.next_naming_push(timeout_ms)
  match pushed {
    None => None
    Some(payload) =>
      match @protocol.parse_notify_subscriber(payload.json_text()) {
        Some(notify) => {
          let key = self.resolve(notify.key)
          if self.registry.is_subscribed(key) {
            let view_key = view_key_of(key)
            let mut instances = notify.instances
            let mut ignored = false
            if instances.length() == 0 {
              // An empty push is ambiguous: right after a subscribe the server
              // may push before it has loaded the service, but a service that
              // really shrank to zero pushes empty too. Ask the server which it
              // is, scoped to the same clusters the subscription uses. Include
              // unhealthy instances: this is asking whether the service has
              // instances at all, not whether any can take traffic.
              let clusters = self.registry.clusters_of(key)
              let refreshed : Array[@types.Instance]? = Some(
                self.get_all_instances(key, clusters, false),
              ) catch {
                _ => None
              }
              let (resolved_instances, kept) = resolve_empty_push(
                refreshed,
                self.views.get(view_key),
              )
              instances = resolved_instances
              ignored = kept
            }
            self.views[view_key] = instances
            Some({ key, instances, empty_push_ignored: ignored, })
          } else {
            None
          }
        }
        None => None
      }
  }
}

///|
/// The instances of a service that may take traffic right now.
///
/// One query, then the local filter: `healthy && enabled && weight > 0`. The
/// filter is applied here rather than asked of the server because a server that
/// answers `healthyOnly=true` still returns disabled, zero-weight instances —
/// "healthy" is about health checks, not about routing.
pub async fn NamingService::select_instances(
  self : NamingService,
  key : @types.ServiceKey,
  clusters : String,
) -> Array[@types.Instance] raise @types.NacosError {
  let all = self.get_all_instances(key, clusters, true)
  selectable(all)
}

///|
/// Pick one instance to call, by weight.
///
/// Returns `None` when nothing is selectable — which during a deploy is normal,
/// and is the caller's cue to fall back rather than to treat it as an error.
///
/// The roll is drawn from the millisecond clock, not a PRNG: the only property
/// that matters is that two processes do not pick in lockstep, and a caller that
/// wants reproducible distribution can call `weighted_pick` directly.
pub async fn NamingService::select_one(
  self : NamingService,
  key : @types.ServiceKey,
  clusters : String,
) -> @types.Instance? raise @types.NacosError {
  let candidates = self.select_instances(key, clusters)
  let roll = (@async.now() % 1000).to_double() / 1000.0
  weighted_pick(candidates, roll)
}

///|
/// How many services are being watched.
pub fn NamingService::subscription_count(self : NamingService) -> Int32 {
  self.registry.subscription_count()
}

///|
/// How many instances this client has registered: ephemeral ones it will
/// re-register after a reconnect, plus persistent ones the server keeps.
pub fn NamingService::registration_count(self : NamingService) -> Int32 {
  self.registry.registration_count()
}
