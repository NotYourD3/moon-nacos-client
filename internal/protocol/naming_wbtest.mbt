// Whitebox tests for the service-discovery protocol.
//
// Field names are pinned to `alibaba/nacos/api/.../naming/remote/{request,response}`
// and `pojo/Instance.java`. The server binds by field name through Jackson, so a
// rename here is a silent no-op on the wire — which is exactly what these tests
// exist to catch.

///|
fn sample_service() -> @types.ServiceKey {
  @types.ServiceKey::new("order-service")
}

///|
fn sample_instance() -> @types.Instance {
  @types.Instance::new("10.0.0.7", 8080)
}

///|
/// Read `outer[inner]` so nested objects can be asserted without repeating the
/// unwrapping at every test.
fn nested(json : Json, outer : String, inner : String) -> Json? {
  match json_field(json, outer) {
    Some(object) => json_field(object, inner)
    None => None
  }
}

///|
test "register body carries the three-part key, the type and the instance" {
  let body = instance_request_body(
    "r1",
    sample_service().with_namespace("dev"),
    REGISTER_INSTANCE,
    sample_instance(),
  )
  let json = parse_body(body)
  assert_eq(json_field_string(json, "namespace"), "dev")
  assert_eq(json_field_string(json, "serviceName"), "order-service")
  assert_eq(json_field_string(json, "groupName"), "DEFAULT_GROUP")
  assert_eq(json_field_string(json, "type"), "registerInstance")
  assert_eq(json_field_string(json, "requestId"), "r1")
  assert_true(nested(json, "instance", "ip") is Some(_))
}

///|
test "deregister differs only in the type string" {
  let body = instance_request_body(
    "r2",
    sample_service(),
    DEREGISTER_INSTANCE,
    sample_instance(),
  )
  let json = parse_body(body)
  assert_eq(json_field_string(json, "type"), "deregisterInstance")
  // The instance has to travel on a deregistration too: the server keys on
  // ip:port, not on the service alone.
  match nested(json, "instance", "port") {
    Some(Number(port, ..)) => assert_eq(port, 8080.0)
    _ => fail("instance.port missing")
  }
}

///|
test "register body sends every instance field the server reads" {
  let instance = sample_instance()
    .with_weight(2.5)
    .with_cluster("zone-a")
    .with_metadata(Map([("version", "1.2.0")]))
  let body = instance_request_body(
    "r3",
    sample_service(),
    REGISTER_INSTANCE,
    instance,
  )
  let json = parse_body(body)
  match json_field(json, "instance") {
    Some(object) => {
      assert_eq(json_field_string(object, "ip"), "10.0.0.7")
      assert_eq(json_field_string(object, "clusterName"), "zone-a")
      assert_eq(json_field_string(object, "serviceName"), "order-service")
      match json_field(object, "weight") {
        Some(Number(weight, ..)) => assert_eq(weight, 2.5)
        _ => fail("weight missing")
      }
      // Ephemeral must be explicit: the server treats its absence as the
      // class default, and a client that means "tied to my connection" cannot
      // leave it to chance.
      match json_field(object, "ephemeral") {
        Some(True) => ()
        _ => fail("ephemeral should be true")
      }
    }
    None => fail("instance object missing")
  }
}

///|
test "query body always names the namespace, even the public one" {
  let body = service_query_body("r1", sample_service(), "", false)
  let json = parse_body(body)
  // Opposite of the config path, which omits an empty tenant. The Java naming
  // client sends the empty namespace, so matching it removes a difference the
  // server would have to tolerate.
  assert_eq(json_field_string(json, "namespace"), "")
  assert_eq(json_field_string(json, "cluster"), "")
  assert_eq(json_field_int(json, "udpPort"), 0)
  match json_field(json, "healthyOnly") {
    Some(False) => ()
    _ => fail("healthyOnly should be false")
  }
}

///|
test "query body carries the cluster filter and healthy-only flag" {
  let json = parse_body(service_query_body("r1", sample_service(), "a,b", true))
  assert_eq(json_field_string(json, "cluster"), "a,b")
  match json_field(json, "healthyOnly") {
    Some(True) => ()
    _ => fail("healthyOnly should be true")
  }
}

///|
test "subscribe body distinguishes subscribe from unsubscribe" {
  let on = parse_body(subscribe_service_body("r1", sample_service(), "a", true))
  let off = parse_body(
    subscribe_service_body("r2", sample_service(), "a", false),
  )
  match json_field(on, "subscribe") {
    Some(True) => ()
    _ => fail("expected subscribe = true")
  }
  match json_field(off, "subscribe") {
    Some(False) => ()
    _ => fail("expected subscribe = false")
  }
  assert_eq(json_field_string(off, "clusters"), "a")
}

///|
test "query response yields instances with the Java defaults filled in" {
  // A server is free to omit fields that are at their default; a weight of 0
  // or a non-ephemeral instance would both be wrong guesses.
  let body = "{\"resultCode\":200,\"serviceInfo\":{\"name\":\"order-service\",\"groupName\":\"DEFAULT_GROUP\",\"hosts\":[{\"ip\":\"10.0.0.7\",\"port\":8080},{\"ip\":\"10.0.0.8\",\"port\":8081,\"weight\":3,\"healthy\":false,\"ephemeral\":false,\"metadata\":{\"zone\":\"b\"}}]}}"
  let instances = parse_query_service_response(body)
  assert_eq(instances.length(), 2)
  assert_eq(instances[0].weight, 1.0)
  assert_true(instances[0].ephemeral)
  assert_true(instances[0].healthy)
  assert_eq(instances[1].weight, 3.0)
  assert_false(instances[1].healthy)
  assert_false(instances[1].ephemeral)
  assert_eq(instances[1].metadata.get("zone"), Some("b"))
}

///|
test "a service with no hosts reads as an empty list, not an error" {
  let empty = "{\"resultCode\":200,\"serviceInfo\":{\"name\":\"order-service\",\"hosts\":[]}}"
  assert_eq(parse_query_service_response(empty).length(), 0)
  // No serviceInfo at all is the other spelling of the same answer.
  assert_eq(parse_query_service_response("{\"resultCode\":200}").length(), 0)
}

///|
test "a host with no ip is dropped rather than surfacing as an empty address" {
  let body = "{\"resultCode\":200,\"serviceInfo\":{\"hosts\":[{\"port\":1},{\"ip\":\"10.0.0.9\",\"port\":9}]}}"
  let instances = parse_query_service_response(body)
  assert_eq(instances.length(), 1)
  assert_eq(instances[0].to_string(), "10.0.0.9:9")
}

///|
test "subscribe response carries the initial instance list" {
  let body = "{\"resultCode\":200,\"serviceInfo\":{\"name\":\"order-service\",\"hosts\":[{\"ip\":\"10.0.0.7\",\"port\":8080,\"ephemeral\":true}]}}"
  let instances = parse_subscribe_service_response(body)
  assert_eq(instances.length(), 1)
  assert_eq(instances[0].ip, "10.0.0.7")
}

///|
test "notify push names its service and carries the whole list" {
  let body = "{\"namespace\":\"dev\",\"serviceName\":\"order-service\",\"groupName\":\"DEFAULT_GROUP\",\"serviceInfo\":{\"name\":\"order-service\",\"hosts\":[{\"ip\":\"10.0.0.7\",\"port\":8080}]}}"
  match parse_notify_subscriber(body) {
    Some(notify) => {
      assert_eq(notify.key.service_name, "order-service")
      assert_eq(notify.key.group_name, "DEFAULT_GROUP")
      assert_eq(notify.key.namespace_id, "dev")
      // The list is the current state, not a delta — nothing to re-query.
      assert_eq(notify.instances.length(), 1)
    }
    None => fail("notify should parse")
  }
}

///|
test "a push with no service name is rejected" {
  // Nothing can be routed without a key; inventing an empty one would deliver
  // an instance list to whichever subscriber asked first.
  let body = "{\"serviceInfo\":{\"hosts\":[{\"ip\":\"10.0.0.7\",\"port\":8080}]}}"
  assert_true(parse_notify_subscriber(body) is None)
}

///|
test "push routing separates the two halves of the API" {
  assert_true(is_naming_push("NotifySubscriberRequest"))
  assert_false(is_naming_push("ConfigChangeNotifyRequest"))
  assert_true(is_config_push("ConfigChangeNotifyRequest"))
  assert_false(is_config_push("NotifySubscriberRequest"))
}

///|
test "a 2.4.3 notify push carries only serviceInfo" {
  // Verbatim shape from a standalone 2.4.3 server: the inherited namespace,
  // serviceName and groupName are null, and Jackson omits them. A parser that
  // reads the top level first finds no name and drops every push — which is
  // exactly the failure this test pins down.
  let body = "{\"headers\":{},\"requestId\":\"10\",\"serviceInfo\":{\"name\":\"demo-service\",\"groupName\":\"DEFAULT_GROUP\",\"hosts\":[{\"ip\":\"127.0.0.1\",\"port\":19080}]},\"module\":\"naming\"}"
  match parse_notify_subscriber(body) {
    Some(notify) => {
      assert_eq(notify.key.service_name, "demo-service")
      assert_eq(notify.key.group_name, "DEFAULT_GROUP")
      assert_eq(notify.key.namespace_id, "")
      assert_eq(notify.instances.length(), 1)
      assert_eq(notify.instances[0].port, 19080)
    }
    None => fail("a nested-only push should parse")
  }
}

///|
test "grouped service name splits into group and service" {
  let body = "{\"serviceInfo\":{\"name\":\"PAY_GROUP@@order-service\",\"hosts\":[]}}"
  match parse_notify_subscriber(body) {
    Some(notify) => {
      assert_eq(notify.key.service_name, "order-service")
      assert_eq(notify.key.group_name, "PAY_GROUP")
    }
    None => fail("a grouped push should parse")
  }
}

///|
test "missing groupName falls back to the default group" {
  // A subscriber built with `ServiceKey::new` uses DEFAULT_GROUP. A push that
  // omits the group has to resolve to that same key, or `is_subscribed`
  // rejects it and the change is silently lost.
  let body = "{\"serviceInfo\":{\"name\":\"order-service\",\"hosts\":[{\"ip\":\"10.0.0.7\",\"port\":8080}]}}"
  match parse_notify_subscriber(body) {
    Some(notify) => assert_eq(notify.key.group_name, "DEFAULT_GROUP")
    None => fail("a push with no group should still parse")
  }
}

///|
test "nested serviceInfo wins over the top-level fallback" {
  let body = "{\"serviceName\":\"old-name\",\"groupName\":\"OLD\",\"serviceInfo\":{\"name\":\"new-name\",\"groupName\":\"NEW\",\"hosts\":[]}}"
  match parse_notify_subscriber(body) {
    Some(notify) => {
      assert_eq(notify.key.service_name, "new-name")
      assert_eq(notify.key.group_name, "NEW")
    }
    None => fail("should parse")
  }
}

///|
test "a name with two separators is a name, not a group prefix" {
  let body = "{\"serviceInfo\":{\"name\":\"a@@b@@c\",\"hosts\":[]}}"
  match parse_notify_subscriber(body) {
    Some(notify) => assert_eq(notify.key.service_name, "a@@b@@c")
    None => fail("should parse")
  }
}

///|
test "ephemeral instances use InstanceRequest, persistent use PersistentInstanceRequest" {
  let ephemeral = @types.Instance::new("10.0.0.7", 8080)
  // One is stored under the connection and dies with it; the other lives in the
  // server's persistent store. Same body, different payload class.
  assert_eq(instance_request_type(ephemeral), "InstanceRequest")
  assert_eq(
    instance_request_type(ephemeral.with_ephemeral(false)),
    "PersistentInstanceRequest",
  )
}

///|
test "a persistent instance's body still marks it non-ephemeral" {
  let body = instance_request_body(
    "r3",
    sample_service(),
    REGISTER_INSTANCE,
    sample_instance().with_ephemeral(false),
  )
  let json = parse_body(body)
  // The handler selects the persistent store from the payload class, but the
  // stored Instance keeps the flag — a body that says ephemeral=true would
  // produce a persistent record whose own field contradicts it.
  match nested(json, "instance", "ephemeral") {
    Some(False) => ()
    _ => fail("instance.ephemeral should be false")
  }
}

///|
test "service list body carries namespace, group and 1-based paging" {
  let body = service_list_body("r9", "dev", "OPS", 2, 10)
  let json = parse_body(body)
  assert_eq(json_field_string(json, "namespace"), "dev")
  // Listing is group-scoped, not service-scoped: an accidental service name
  // here would make the server filter to nothing.
  assert_eq(json_field_string(json, "serviceName"), "")
  assert_eq(json_field_string(json, "groupName"), "OPS")
  assert_eq(json_field_int(json, "pageNo"), 2)
  assert_eq(json_field_int(json, "pageSize"), 10)
  assert_eq(json_field_string(json, "requestId"), "r9")
}

///|
test "service list response separates group total from this page" {
  let body = "{\"count\":25,\"serviceNames\":[\"order-service\",\"user-service\"],\"resultCode\":200}"
  let list = parse_service_list_response(body)
  assert_eq(list.total_count, 25)
  assert_eq(list.names.length(), 2)
  assert_eq(list.names[0], "order-service")
  assert_eq(list.names[1], "user-service")
}

///|
test "an empty service list page is a normal answer" {
  // A page past the end, or a group with no services: the server omits or
  // empties serviceNames, and that must not be a parse failure.
  let from_empty = parse_service_list_response(
    "{\"count\":0,\"serviceNames\":[],\"resultCode\":200}",
  )
  assert_eq(from_empty.total_count, 0)
  assert_eq(from_empty.names.length(), 0)
  let from_missing = parse_service_list_response(
    "{\"count\":3,\"resultCode\":200}",
  )
  assert_eq(from_missing.total_count, 3)
  assert_eq(from_missing.names.length(), 0)
}

///|
test "non-string service list entries are skipped, not fatal" {
  let list = parse_service_list_response(
    "{\"count\":3,\"serviceNames\":[\"a\",7,null,\"b\"]}",
  )
  assert_eq(list.total_count, 3)
  assert_eq(list.names.length(), 2)
  assert_eq(list.names[0], "a")
  assert_eq(list.names[1], "b")
}

///|
test "service detail keeps clusters and every instance state" {
  let key = @types.ServiceKey::new("order-service").with_namespace("dev")
  let body = "{\"serviceInfo\":{\"name\":\"order-service\",\"groupName\":\"DEFAULT_GROUP\",\"clusters\":\"zone-a,zone-b\",\"hosts\":[{\"ip\":\"10.0.0.7\",\"port\":8080,\"healthy\":true,\"enabled\":true,\"ephemeral\":false},{\"ip\":\"10.0.0.8\",\"port\":8080,\"healthy\":false,\"enabled\":true,\"ephemeral\":true}]},\"resultCode\":200}"
  let detail = parse_service_detail_response(body, key)
  // The detail keeps the cluster label the plain instance query drops.
  assert_eq(detail.clusters, "zone-a,zone-b")
  assert_eq(detail.key.namespace_id, "dev")
  // Both hosts come back even though one is unhealthy: a detail that hid
  // failing nodes would make an outage look like a shrink.
  assert_eq(detail.instance_count(), 2)
  assert_eq(detail.healthy_count(), 1)
  assert_eq(detail.instances[0].ip, "10.0.0.7")
  assert_false(detail.instances[0].ephemeral)
  assert_false(detail.instances[1].healthy)
}

///|
test "a service detail with no serviceInfo reads as empty, not an error" {
  let key = @types.ServiceKey::new("never-registered")
  let detail = parse_service_detail_response("{\"resultCode\":200}", key)
  assert_eq(detail.clusters, "")
  assert_eq(detail.instance_count(), 0)
  assert_eq(detail.healthy_count(), 0)
}
