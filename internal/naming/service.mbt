// Registration, queries and subscriptions against the naming service.
//
// The three operations look symmetric but are not, and the difference decides
// what happens after a reconnect:
//
// - **Query** is stateless. Nothing to replay.
// - **Register** is ephemeral state on the server, tied to this connection. The
//   server drops the instance when the link dies, so the client must register
//   again — and this is the failure nobody notices: the process is up and
//   answering requests while discovery has never heard of it.
// - **Subscribe** is also per connection. The server stops pushing the moment
//   the socket closes, so a subscriber that does not re-subscribe goes silently
//   deaf rather than erroring.
//
// Both replays live in `restore`, which every operation runs first. It is a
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
/// What a subscription delivered: the service that changed, and its instances
/// as the server sees them right now.
///
/// The list is the current truth, not a delta — there is no "which instance was
/// added" in the protocol, and inventing one from two snapshots would be wrong
/// the first time a push is missed.
pub(all) struct ServiceChange {
  key : @types.ServiceKey
  instances : Array[@types.Instance]
  /// True when the server pushed an empty list and the previous view was kept.
  ///
  /// Nacos can push an empty list while a service is between a deregistration
  /// and the next registration — a rollout, not an outage. Tearing down every
  /// connection on that push is how a routine deploy takes the caller down with
  /// it, so the last non-empty view survives and the caller is told it happened
  /// instead of being told the service vanished.
  empty_push_ignored : Bool
}

///|
pub fn NamingService::new(
  connection : @transport.Connection,
  namespace_id : String,
  request_timeout_ms : Int32,
) -> NamingService {
  {
    connection,
    namespace_id,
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
pub async fn NamingService::register_instance(
  self : NamingService,
  key : @types.ServiceKey,
  instance : @types.Instance,
) -> Bool raise @types.NacosError {
  self.restore()
  let resolved = self.resolve(key)
  self.send_instance(resolved, @protocol.REGISTER_INSTANCE, instance)
  self.registry.add_registration(resolved, instance)
  // The registration succeeded against this generation, so the replay state is
  // current up to here.
  self.synced_generation.val = self.connection.generation()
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
  self.restore()
  let resolved = self.resolve(key)
  self.send_instance(resolved, @protocol.DEREGISTER_INSTANCE, instance)
  let _ = self.registry.remove_registration(resolved, instance)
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
  self.restore()
  let resolved = self.resolve(key)
  let _ = self.registry.subscribe(resolved, clusters)
  let instances = self.send_subscribe(resolved, clusters, true)
  if instances.length() > 0 {
    self.views[view_key_of(resolved)] = instances
  }
  self.synced_generation.val = self.connection.generation()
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
  let _ = self.send_subscribe(resolved, clusters, false)
  let _ = self.registry.unsubscribe(resolved)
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
pub async fn NamingService::restore(self : NamingService) -> Unit noraise {
  let generation = self.connection.generation()
  if generation == self.synced_generation.val {
    return
  }
  if self.registry.registration_count() == 0 &&
    self.registry.subscription_count() == 0 {
    self.synced_generation.val = generation
    return
  }
  // Failure — and cancellation — leave the generation stale, so the next
  // operation tries again. Both replays are idempotent on the server, so a
  // half-finished attempt is not a state anyone has to clean up.
  let _ = self.replay() catch { _ => () }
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
  // Registrations first: a service others watch should reappear before this
  // client acts on what it watches. The order also makes a self-registered,
  // self-watching client consistent — it is already in its own instance list by
  // the time the first push arrives.
  for registration in self.registry.registrations() {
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
    // keep handing out addresses that no longer exist.
    if instances.length() > 0 {
      self.views[view_key_of(subscription.key)] = instances
    }
  }
  self.synced_generation.val = self.connection.generation()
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
  let meta = self.connection.request(
    "InstanceRequest",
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
  self.restore()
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
              // Empty push: keep the last view when there is one. See
              // `ServiceChange::empty_push_ignored`.
              match self.views.get(view_key) {
                Some(previous) =>
                  if previous.length() > 0 {
                    instances = previous
                    ignored = true
                  }
                None => ()
              }
            } else {
              self.views[view_key] = instances
            }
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
/// How many instances this client has registered and will re-register.
pub fn NamingService::registration_count(self : NamingService) -> Int32 {
  self.registry.registration_count()
}
