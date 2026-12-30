// Service-discovery types: how a service is named, and what an instance is.
//
// Nacos names a service with a three-part tuple — `serviceName`, `groupName`
// and `namespace` — exactly as the config centre does with `dataId`, `group`
// and `tenant`. The two tuples are *not* interchangeable: a config `group` and
// a naming `groupName` come from the same default but are separate namespaces
// on the server, so they get separate types rather than one struct with two
// spellings.
//
// `namespace` here is the same public/private partition as `tenant` above. The
// server spells the public namespace differently in the two halves: naming
// uses the literal `public`, while config uses `""`. A naming request that
// sends `""` is stored under a namespace nobody else can see, so the naming
// service resolves an empty namespace to `public` before building a request.

///|
/// The group every service lands in when the caller does not say otherwise.
/// Same literal as the config centre's default, and deliberately a separate
/// constant: the two are independent defaults on the server side.
pub let default_group_name : String = "DEFAULT_GROUP"

///|
/// The namespace naming requests use when none is configured. Nacos naming
/// defaults to `public`; config uses `""` for the same namespace.
pub let default_naming_namespace : String = "public"

///|
/// Names one service.
pub(all) struct ServiceKey {
  service_name : String
  group_name : String
  /// Namespace id. `""` means the configured namespace (or `public`).
  namespace_id : String
}

///|
/// A service in `DEFAULT_GROUP` and the public namespace — the common case.
pub fn ServiceKey::new(service_name : String) -> ServiceKey {
  { service_name, group_name: default_group_name, namespace_id: "", }
}

///|
pub fn ServiceKey::with_group(
  self : ServiceKey,
  group_name : String,
) -> ServiceKey {
  { ..self, group_name, }
}

///|
pub fn ServiceKey::with_namespace(
  self : ServiceKey,
  namespace_id : String,
) -> ServiceKey {
  { ..self, namespace_id, }
}

///|
/// `groupName@@serviceName`, the way Nacos prints a service in its logs.
///
/// Not an identity: a service name containing `@@` would print the same as a
/// pair that really has two parts. `equals` is the authority.
pub fn ServiceKey::to_string(self : ServiceKey) -> String {
  self.group_name + "@@" + self.service_name
}

///|
/// Whether two keys address the same service.
pub fn ServiceKey::equals(self : ServiceKey, other : ServiceKey) -> Bool {
  self.service_name == other.service_name &&
  self.group_name == other.group_name &&
  self.namespace_id == other.namespace_id
}

///|
/// One address that serves a service.
///
/// The defaults matter more than the fields: an instance built with
/// `Instance::new("10.0.0.7", 8080)` is healthy, enabled, ephemeral and has
/// weight 1.0, which is what a caller means by "register this address" and
/// exactly what the Java client sends in the same situation.
///
/// **Ephemeral is not a detail.** An ephemeral instance lives as long as the
/// connection that registered it: the server removes it when the gRPC link
/// drops, and the client has to register it again after a reconnect. A
/// non-ephemeral one is written to the server's persistent store through a
/// `PersistentInstanceRequest`, survives disconnects and restarts, needs no
/// client heartbeat, and is not replayed after a reconnect (see
/// `Instance::with_ephemeral`).
pub(all) struct Instance {
  ip : String
  port : Int32
  weight : Double
  healthy : Bool
  enabled : Bool
  ephemeral : Bool
  /// `""` means the default cluster, which is also what an empty
  /// `clusterName` means to the server.
  cluster_name : String
  /// Caller metadata, surfaced to anyone who queries the service. Free-form,
  /// and the usual place to put a version or a zone.
  metadata : Map[String, String]
  /// Assigned by the server for ephemeral instances; `""` when the caller did
  /// not supply one, which is the normal case.
  instance_id : String
}

///|
/// An address with the defaults a registration wants: weight 1, healthy,
/// enabled, ephemeral, default cluster, no metadata.
pub fn Instance::new(ip : String, port : Int32) -> Instance {
  {
    ip,
    port,
    weight: 1.0,
    healthy: true,
    enabled: true,
    ephemeral: true,
    cluster_name: "",
    metadata: Map([]),
    instance_id: "",
  }
}

///|
pub fn Instance::with_weight(self : Instance, weight : Double) -> Instance {
  { ..self, weight, }
}

///|
pub fn Instance::with_cluster(
  self : Instance,
  cluster_name : String,
) -> Instance {
  { ..self, cluster_name, }
}

///|
pub fn Instance::with_metadata(
  self : Instance,
  metadata : Map[String, String],
) -> Instance {
  { ..self, metadata, }
}

///|
/// Mark the instance persistent: the server keeps it after the connection that
/// registered it is gone.
///
/// A persistent instance is sent as a `PersistentInstanceRequest`, stored by the
/// server by `ip:port` in its persistent store, and is not tied to this
/// connection's lifetime:
///
/// - it stays discoverable after the client disconnects, crashes or restarts;
/// - it needs **no client heartbeat** — the server's own health checkers (when
///   configured) decide its health, otherwise it stays as registered;
/// - it is **not replayed** after a reconnect, because the server never lost it.
///
/// Deregistering it uses the same persistent path. An instance left behind by a
/// process that exits without deregistering stays until someone removes it, so
/// persistent registrations are the caller's to clean up.
pub fn Instance::with_ephemeral(self : Instance, ephemeral : Bool) -> Instance {
  { ..self, ephemeral, }
}

///|
pub fn Instance::with_instance_id(
  self : Instance,
  instance_id : String,
) -> Instance {
  { ..self, instance_id, }
}

///|
/// Whether two instances name the same endpoint. Weight and metadata are
/// deliberately excluded: they describe the endpoint, they do not identify it,
/// and two registrations of one address differing only in weight are the same
/// registration being updated.
pub fn Instance::same_endpoint(self : Instance, other : Instance) -> Bool {
  self.ip == other.ip && self.port == other.port
}

///|
/// Whether this instance may take traffic at all.
///
/// Three conditions, and each of them is someone's explicit decision: `healthy`
/// is the server's verdict, `enabled` is an operator draining the node, and
/// `weight > 0` is the instance asking for no traffic. Routing code that skips
/// any of them sends requests to something that said no.
pub fn Instance::is_selectable(self : Instance) -> Bool {
  self.healthy && self.enabled && self.weight > 0.0
}

///|
/// `ip:port`, for logs and errors.
pub fn Instance::to_string(self : Instance) -> String {
  self.ip + ":" + self.port.to_string()
}

///|
/// What a subscription delivered: the service that changed, and its instances
/// as the server sees them right now.
///
/// The list is the current truth, not a delta — there is no "which instance was
/// added" in the protocol, and inventing one from two snapshots would be wrong
/// the first time a push is missed.
///
/// Lives in `types` rather than the internal `naming` package so that callers
/// outside this module can read its fields: an internal type behind a public
/// alias is a name without a body, and `change.instances` would not compile
/// for an external user.
pub(all) struct ServiceChange {
  key : ServiceKey
  instances : Array[Instance]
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
/// One page of service names in a group.
///
/// `total_count` is how many services the server has in that group, *not* the
/// size of this page: a group with 30 services answers a page of 10 with
/// `total_count = 30` and `names.length() = 10`. Use it to decide whether a
/// next page exists instead of inferring from `names`.
///
/// The server returns plain service names (the group prefix is stripped in the
/// reply); the group is the one the caller listed.
pub(all) struct ServiceList {
  total_count : Int32
  names : Array[String]
}

///|
/// A service as the server describes it right now: the clusters its instances
/// are in, and every instance — healthy or unhealthy, enabled or disabled.
pub(all) struct ServiceDetail {
  key : ServiceKey
  /// Comma-separated cluster names reported by the server; `""` when no
  /// instance belongs to a named cluster.
  clusters : String
  instances : Array[Instance]
}

///|
/// How many instances the detail lists, in any state.
pub fn ServiceDetail::instance_count(self : ServiceDetail) -> Int32 {
  self.instances.length()
}

///|
/// How many of the listed instances report `healthy = true`.
///
/// Counts the server's health verdict, not routability: a healthy but disabled
/// or zero-weight instance is still counted. Use `Instance::is_selectable` on
/// the instances for the routing question.
pub fn ServiceDetail::healthy_count(self : ServiceDetail) -> Int32 {
  let mut n = 0
  for instance in self.instances {
    if instance.healthy {
      n += 1
    }
  }
  n
}
