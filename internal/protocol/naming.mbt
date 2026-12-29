// The service-discovery half of the protocol: request bodies going out,
// response and push bodies coming back.
//
// Field names are read off the Java classes under
// `alibaba/nacos/api/src/main/java/com/alibaba/nacos/api/naming/`:
//
//   AbstractNamingRequest  { namespace_id, serviceName, groupName }   (all naming calls)
//   InstanceRequest        + { type, instance }                    type = registerInstance
//                                                                        / deregisterInstance
//   PersistentInstanceRequest — same body as InstanceRequest, different
//                          payload class; used for `ephemeral = false`
//   ServiceQueryRequest    + { cluster, healthyOnly, udpPort }
//   ServiceListRequest     + { pageNo, pageSize, selector }        (serviceName ""
//                                                                  and groupName = the
//                                                                  group to list)
//   SubscribeServiceRequest + { subscribe, clusters }
//
//   InstanceResponse        — no body of interest, resultCode is the answer
//   QueryServiceResponse    — { serviceInfo: { name, groupName, clusters, hosts: [Instance] } }
//   ServiceListResponse     — { count, serviceNames: [String] }; count is the
//                          total in the group, serviceNames is one page
//   SubscribeServiceResponse — same `serviceInfo` shape as a query
//   NotifySubscriberRequest — { serviceInfo } only                       (server push)
//
// Two differences from the config half are worth stating, because carrying the
// config habits over would be wrong:
//
// - `namespace` is **always** sent, even when it is empty. The Java client does
//   the same; an absent namespace is not the same request as a public-namespace
//   one on the naming path.
// - A naming push carries the *whole* instance list, not a key to re-read. The
//   config centre deliberately sends only the key so the server never has to
//   serialise content per listener; naming does the opposite, because the list
//   is small and a re-query would double the round trips.

///|
/// `NamingRemoteConstants.REGISTER_INSTANCE`.
pub const REGISTER_INSTANCE : String = "registerInstance"

///|
/// `NamingRemoteConstants.DE_REGISTER_INSTANCE`.
pub const DEREGISTER_INSTANCE : String = "deregisterInstance"

///|
/// Payload type of an ephemeral register/deregister: the server hands it to
/// `InstanceRequestHandler`, which stores the instance under the connection.
pub const INSTANCE_REQUEST : String = "InstanceRequest"

///|
/// Payload type of a persistent register/deregister: the server hands it to
/// `PersistentInstanceRequestHandler`, which stores the instance in the
/// persistent client manager keyed by `ip:port`, independent of the connection.
///
/// The body is identical to an `InstanceRequest` (same inner `type` string,
/// same `instance` object); only the payload `type` field differs, and sending
/// the wrong one is not an error the server reports — it silently files a
/// persistent instance as an ephemeral one that disappears on disconnect.
pub const PERSISTENT_INSTANCE_REQUEST : String = "PersistentInstanceRequest"

///|
/// The payload type for registering or deregistering `instance`.
///
/// Mirrors `NamingGrpcClientProxy`: ephemeral instances take `InstanceRequest`,
/// persistent ones take `PersistentInstanceRequest`. Deregistration must pick
/// the same one as registration, because the two live in separate server-side
/// stores and asking the wrong one is an idempotent no-op that leaves the
/// instance listed.
pub fn instance_request_type(instance : @types.Instance) -> String {
  if instance.ephemeral {
    INSTANCE_REQUEST
  } else {
    PERSISTENT_INSTANCE_REQUEST
  }
}

///|
/// The three fields every naming request starts with.
fn naming_head(key : @types.ServiceKey) -> String {
  "\"namespace\":\"" +
  json_escape(key.namespace_id) +
  "\",\"serviceName\":\"" +
  json_escape(key.service_name) +
  "\",\"groupName\":\"" +
  json_escape(key.group_name) +
  "\","
}

///|
/// The `Instance` object as Jackson would write it.
///
/// `serviceName` is filled in from the key rather than taken from the instance:
/// the handler reads it off the request, but the Java client fills both, and a
/// server that ever switches to the nested copy should not see an empty one.
fn instance_json(key : @types.ServiceKey, instance : @types.Instance) -> String {
  let mut out = "{"
  out += "\"instanceId\":\"" + json_escape(instance.instance_id) + "\","
  out += "\"ip\":\"" + json_escape(instance.ip) + "\","
  out += "\"port\":" + instance.port.to_string() + ","
  out += "\"weight\":" + instance.weight.to_string() + ","
  out += "\"healthy\":" +
    (if instance.healthy { "true" } else { "false" }) +
    ","
  out += "\"enabled\":" +
    (if instance.enabled { "true" } else { "false" }) +
    ","
  out += "\"ephemeral\":" +
    (if instance.ephemeral { "true" } else { "false" }) +
    ","
  out += "\"clusterName\":\"" + json_escape(instance.cluster_name) + "\","
  out += "\"serviceName\":\"" + json_escape(key.service_name) + "\","
  out += "\"metadata\":" + json_string_map(instance.metadata)
  out + "}"
}

///|
/// Body of an `InstanceRequest` — the register and deregister call, which differ
/// only in the `type` string.
///
/// There is no acknowledgement field to set and no expected-state to assert: a
/// registration overwrites whatever the server had for that endpoint, and a
/// deregistration of an endpoint that is not registered is accepted.
pub fn instance_request_body(
  request_id : String,
  key : @types.ServiceKey,
  type_name : String,
  instance : @types.Instance,
) -> String {
  let mut out = "{"
  out += naming_head(key)
  out += "\"type\":\"" + json_escape(type_name) + "\","
  out += "\"instance\":" + instance_json(key, instance) + ","
  out += request_tail(request_id)
  out + "}"
}

///|
/// Body of a `ServiceQueryRequest`.
///
/// `clusters` is a comma-separated list, not an array, and `""` means "every
/// cluster". `udp_port` is 0 because this client never asks for the UDP push
/// channel that 1.x used — leaving it at 0 is what makes the server answer over
/// gRPC instead.
pub fn service_query_body(
  request_id : String,
  key : @types.ServiceKey,
  clusters : String,
  healthy_only : Bool,
) -> String {
  let mut out = "{"
  out += naming_head(key)
  out += "\"cluster\":\"" + json_escape(clusters) + "\","
  out += "\"healthyOnly\":" +
    (if healthy_only { "true" } else { "false" }) +
    ","
  out += "\"udpPort\":0,"
  out += request_tail(request_id)
  out + "}"
}

///|
/// Body of a `ServiceListRequest`.
///
/// The header carries the namespace and the group to list; `serviceName` is
/// empty because this call is not about one service. `pageNo` is **1-based** —
/// the server computes `(pageNo - 1) * pageSize` — and `pageSize` is the page
/// length, not an offset.
///
/// `selector` is omitted on purpose: 2.4.3's handler ignores it, and leaving it
/// out keeps the body identical to the Java client's call without a selector.
pub fn service_list_body(
  request_id : String,
  namespace_id : String,
  group_name : String,
  page_no : Int32,
  page_size : Int32,
) -> String {
  let mut out = "{"
  out += "\"namespace\":\"" + json_escape(namespace_id) + "\","
  out += "\"serviceName\":\"\","
  out += "\"groupName\":\"" + json_escape(group_name) + "\","
  out += "\"pageNo\":" + page_no.to_string() + ","
  out += "\"pageSize\":" + page_size.to_string() + ","
  out += request_tail(request_id)
  out + "}"
}

///|
/// Body of a `SubscribeServiceRequest`.
///
/// `subscribe = true` adds this service to the connection's subscription set and
/// answers with the current instance list; `false` removes it. Like the config
/// listen call, the set is **per connection** and dies with the socket, so a
/// reconnect has to send this again — see `NamingService::restore`.
pub fn subscribe_service_body(
  request_id : String,
  key : @types.ServiceKey,
  clusters : String,
  subscribe : Bool,
) -> String {
  let mut out = "{"
  out += naming_head(key)
  out += "\"subscribe\":" + (if subscribe { "true" } else { "false" }) + ","
  out += "\"clusters\":\"" + json_escape(clusters) + "\","
  out += request_tail(request_id)
  out + "}"
}

///|
/// A `ServiceInfo` reduced to what a client needs: which service it is, and the
/// addresses serving it.
///
/// `name`/`groupName` are read back rather than assumed, because a push names
/// the service it is about and that is the only way to tell a push for a
/// service we watch from one for a service we once watched.
pub(all) struct ServiceInfo {
  name : String
  group_name : String
  /// Comma-separated clusters the server reports for this service, or `""`.
  clusters : String
  instances : Array[@types.Instance]
}

///|
/// Read one `Instance` out of a JSON object.
///
/// Every field falls back to the value the Java class defaults to, so a server
/// that omits `weight` or `ephemeral` produces a usable instance rather than a
/// zero-weight, non-ephemeral one — the latter would silently turn a
/// registration into a persistent one.
fn instance_of(json : Json) -> @types.Instance {
  let weight = match json_field(json, "weight") {
    Some(Number(number, ..)) => number
    _ => 1.0
  }
  let healthy = match json_field(json, "healthy") {
    Some(False) => false
    _ => true
  }
  let enabled = match json_field(json, "enabled") {
    Some(False) => false
    _ => true
  }
  let ephemeral = match json_field(json, "ephemeral") {
    Some(False) => false
    _ => true
  }
  {
    ip: json_field_string(json, "ip"),
    port: json_field_int(json, "port"),
    weight,
    healthy,
    enabled,
    ephemeral,
    cluster_name: json_field_string(json, "clusterName"),
    metadata: json_field_string_map(json, "metadata"),
    instance_id: json_field_string(json, "instanceId"),
  }
}

///|
/// Read a `metadata` object. Values are strings on the server; a non-string is
/// dropped rather than stringified, because a caller that wrote a number meant
/// something its own code will read back.
fn json_field_string_map(json : Json, key : String) -> Map[String, String] {
  let out : Map[String, String] = Map([])
  match json_field(json, key) {
    Some(Object(fields)) =>
      for name, value in fields {
        match value {
          String(text) => out[name] = text
          _ => ()
        }
      }
    _ => ()
  }
  out
}

///|
/// Read the `serviceInfo` object of a query or subscribe reply.
///
/// A reply with no `serviceInfo` at all is not an error: it is what a server
/// sends for a service with nothing registered, and it must read as an empty
/// list rather than a parse failure.
fn service_info_of(json : Json) -> ServiceInfo {
  let instances : Array[@types.Instance] = []
  let mut name = ""
  let mut group_name = ""
  let mut clusters = ""
  match json_field(json, "serviceInfo") {
    Some(info) => {
      name = json_field_string(info, "name")
      group_name = json_field_string(info, "groupName")
      clusters = json_field_string(info, "clusters")
      match json_field(info, "hosts") {
        Some(Array(hosts)) =>
          for host in hosts {
            let instance = instance_of(host)
            if instance.ip != "" {
              instances.push(instance)
            }
          }
        _ => ()
      }
    }
    None => ()
  }
  { name, group_name, clusters, instances, }
}

///|
/// Read a `QueryServiceResponse`.
///
/// An empty list is the normal answer for a service that exists but has no
/// healthy instance — the server reports that as a success with no hosts, not as
/// an error, so "nothing is registered" has to be an empty array here rather
/// than an exception.
pub fn parse_query_service_response(
  body : String,
) -> Array[@types.Instance] raise @types.NacosError {
  service_info_of(parse_body(body)).instances
}

///|
/// Read a `QueryServiceResponse` as a service detail, keeping the clusters the
/// server reports alongside the hosts.
///
/// Same body as the instance query; the difference is that the detail keeps the
/// server's `clusters` label instead of discarding it. A missing `serviceInfo`
/// reads as a service with no instances rather than a parse failure, the same
/// way a query does.
pub fn parse_service_detail_response(
  body : String,
  key : @types.ServiceKey,
) -> @types.ServiceDetail raise @types.NacosError {
  let info = service_info_of(parse_body(body))
  { key, clusters: info.clusters, instances: info.instances, }
}

///|
/// Read a `ServiceListResponse`: the total number of services in the group and
/// one page of their names.
///
/// `count` is the total before pagination — a group with 30 services answers
/// page 1 of size 10 with `count = 30` and 10 names. `serviceNames` is a page,
/// so an empty page is normal (page past the end, or an empty group) and not an
/// error.
///
/// A malformed entry (non-string) is skipped instead of aborting the whole
/// page: one bad element should not hide the twenty valid names next to it.
pub fn parse_service_list_response(
  body : String,
) -> @types.ServiceList raise @types.NacosError {
  let json = parse_body(body)
  let names : Array[String] = []
  match json_field(json, "serviceNames") {
    Some(Array(items)) =>
      for item in items {
        match item {
          String(text) => names.push(text)
          _ => ()
        }
      }
    _ => ()
  }
  { total_count: json_field_int(json, "count"), names, }
}

///|
/// Read a `SubscribeServiceResponse`: the same `serviceInfo` shape as a query,
/// carrying the instances the server has right now.
///
/// This is how a subscriber gets its *initial* value. Ignoring it means the
/// first notification after a change is the first thing the caller ever sees,
/// which for a service that does not change again is never.
pub fn parse_subscribe_service_response(
  body : String,
) -> Array[@types.Instance] raise @types.NacosError {
  service_info_of(parse_body(body)).instances
}

///|
/// A `NotifySubscriberRequest` decoded.
pub(all) struct SubscriberNotify {
  key : @types.ServiceKey
  instances : Array[@types.Instance]
}

///|
/// Split the grouped name a `ServiceInfo` may carry.
///
/// `ServiceInfo.name` is the plain service name on some paths and
/// `groupName@@serviceName` on others (`getGroupedServiceName()` prefixes it
/// when a group is set). Both spellings show up on a 2.4.3 server, so a parser
/// that assumes either one drops pushes for the other.
///
/// A name with more than one `@@` is left alone: it is a service name that
/// happens to contain the separator, not a group prefix.
fn split_grouped_name(name : String, group : String) -> (String, String) {
  let parts = name.split("@@").to_array()
  if parts.length() == 2 && parts[0] != "" && parts[1] != "" {
    (parts[1].to_owned(), parts[0].to_owned())
  } else {
    // The group is what makes a push routable back to a subscription. When the
    // server omits it, the default is the only value a `ServiceKey::new` caller
    // could have subscribed with.
    (name, if group == "" { @types.default_group_name } else { group })
  }
}

///|
/// Read a `NotifySubscriberRequest`.
///
/// **The service name is not where the class definition suggests.** A 2.4.3
/// server builds the push with
/// `NotifySubscriberRequest.buildNotifySubscriberRequest(serviceInfo)`, whose
/// constructor sets only `serviceInfo`; the inherited `serviceName`,
/// `groupName` and `namespace` stay null and Jackson omits them. The real body
/// is:
///
///   {"headers":{},"requestId":"10",
///    "serviceInfo":{"name":"demo-service","groupName":"DEFAULT_GROUP","hosts":[...]},
///    "module":"naming"}
///
/// So the key comes from the nested `serviceInfo`, and the top-level fields are
/// only a fallback for a server that does fill them in. Reading the top level
/// first — the obvious thing to do from the Java class — makes every push look
/// nameless and silently drops it.
///
/// `namespace` is on neither object. A connection is bound to one namespace,
/// and `NamingService::resolve` fills the key in from the client's own config;
/// a push cannot be for a different namespace on the same connection.
///
/// A push with no service name anywhere is dropped (`None`) rather than given
/// an empty key — nothing can be routed with it.
pub fn parse_notify_subscriber(
  body : String,
) -> SubscriberNotify? raise @types.NacosError {
  let json = parse_body(body)
  let info = service_info_of(json)
  let nested_name = info.name
  let raw_name = if nested_name != "" {
    nested_name
  } else {
    json_field_string(json, "serviceName")
  }
  if raw_name == "" {
    return None
  }
  let group = if info.group_name != "" {
    info.group_name
  } else {
    json_field_string(json, "groupName")
  }
  let (service_name, group_name) = split_grouped_name(raw_name, group)
  Some({
    key: {
      service_name,
      group_name,
      namespace_id: json_field_string(json, "namespace"),
    },
    instances: info.instances,
  })
}

///|
/// Whether a pushed payload is a service-instance notification.
pub fn is_naming_push(type_name : String) -> Bool {
  type_name == "NotifySubscriberRequest"
}

///|
/// Which queue a business push belongs on.
///
/// The two halves of the API share one push stream, so the dispatcher has to
/// choose a queue before either consumer runs. Routing on `metadata.type` is the
/// whole decision, and doing it in one place keeps the two consumers from
/// stealing each other's messages.
pub fn is_config_push(type_name : String) -> Bool {
  type_name == "ConfigChangeNotifyRequest"
}
