// Service catalogue against a live Nacos: list services in a group, page
// through them, and read one service's detail.
//
//   timeout 30 moon run cmd/catalog
//
// The run creates two services in a fresh group (registered as ephemeral
// instances so the server has something to list), checks the group total and
// paging, reads one service's detail, then deregisters both. `RESULT: PASS` on
// the last line means every assertion held.

///|
const SERVER : String = "127.0.0.1:8848"

///|
fn log(line : String) -> Unit {
  eprintln("[catalog] " + line)
}

///|
fn contains(names : Array[String], wanted : String) -> Bool {
  let mut found = false
  for name in names {
    if name == wanted {
      found = true
    }
  }
  found
}

///|
fn render(names : Array[String]) -> String {
  let mut out = "["
  for i, name in names {
    if i > 0 {
      out += ", "
    }
    out += name
  }
  out + "]"
}

///|
/// Poll the detail until `accept` holds; a write can be visible on the list
/// path a moment before the query path catches up.
async fn wait_detail(
  naming : @moon-nacos-client.NamingClient,
  key : @moon-nacos-client.ServiceKey,
  accept : (@moon-nacos-client.ServiceDetail) -> Bool,
) -> @moon-nacos-client.ServiceDetail {
  let mut current = naming.get_service_detail(key) catch {
    _ => { key, clusters: "", instances: [], }
  }
  for _ in 0..<50 {
    if accept(current) {
      return current
    }
    @async.sleep(100)
    current = naming.get_service_detail(key) catch {
      _ => { key, clusters: "", instances: [], }
    }
  }
  current
}

///|
async fn main {
  let stamp = (@async.now() % 100000000).to_string()
  let group_name = "CAT_" + stamp
  let key_a = @moon-nacos-client.ServiceKey::new("catalog-a").with_group(
    group_name,
  )
  let key_b = @moon-nacos-client.ServiceKey::new("catalog-b").with_group(
    group_name,
  )
  let missing = @moon-nacos-client.ServiceKey::new("catalog-missing").with_group(
    group_name,
  )
  let first = @moon-nacos-client.Instance::new("10.0.0.7", 8080)
  let second = @moon-nacos-client.Instance::new("10.0.0.8", 8080)
  @async.with_task_group(group => {
    let client = @moon-nacos-client.NacosClient::connect(
      group,
      server_addr=SERVER,
    ) catch {
      err => {
        log("connect failed: " + err.to_string())
        log("RESULT: FAIL")
        return
      }
    }
    let naming = client.naming()
    let _ = naming.register_instance(key_a, first) catch { _ => false }
    let _ = naming.register_instance(key_b, second) catch { _ => false }
    // Let the two registrations materialise as listable services.
    let mut listed_ok = false
    let mut full_names : Array[String] = []
    for _ in 0..<50 {
      let page = naming.list_services(group_name, 1, 10) catch {
        _ => { total_count: 0, names: [], }
      }
      full_names = page.names
      if page.total_count == 2 &&
        contains(page.names, "catalog-a") &&
        contains(page.names, "catalog-b") {
        listed_ok = true
        log(
          "LIST total=" +
          page.total_count.to_string() +
          " names=" +
          render(page.names),
        )
        break
      }
      @async.sleep(100)
    }
    if !listed_ok {
      log("LIST expected 2 names, got " + render(full_names))
    }
    // Paging: page 1 of size 1 holds one name, page 3 is past the end, and the
    // total stays 2 on both — it is the group total, not the page length.
    let one = naming.list_services(group_name, 1, 1) catch {
      _ => { total_count: -1, names: [], }
    }
    let past = naming.list_services(group_name, 3, 1) catch {
      _ => { total_count: -1, names: [], }
    }
    log(
      "PAGE first=" +
      one.names.length().to_string() +
      " total=" +
      one.total_count.to_string() +
      " past_end=" +
      past.names.length().to_string() +
      " total=" +
      past.total_count.to_string(),
    )
    let paging_ok = one.total_count == 2 &&
      one.names.length() == 1 &&
      past.total_count == 2 &&
      past.names.length() == 0
    // An empty group name means DEFAULT_GROUP; the call must succeed even when
    // that group holds services from other runs.
    let default_page = naming.list_services("", 1, 10) catch {
      _ => { total_count: -1, names: [], }
    }
    log("DEFAULT_GROUP total=" + default_page.total_count.to_string())
    // Detail: all instances and their states, plus the server's cluster label.
    let detail = wait_detail(naming, key_a, d => d.instance_count() == 1)
    log(
      "DETAIL key=" +
      detail.key.to_string() +
      " clusters=\"" +
      detail.clusters +
      "\" instances=" +
      detail.instance_count().to_string() +
      " healthy=" +
      detail.healthy_count().to_string(),
    )
    let detail_ok = detail.instance_count() == 1 &&
      detail.healthy_count() == 1 &&
      detail.instances[0].ip == "10.0.0.7" &&
      detail.instances[0].port == 8080
    let empty = naming.get_service_detail(missing) catch {
      _ => { key: missing, clusters: "", instances: [], }
    }
    log(
      "MISSING instances=" +
      empty.instance_count().to_string() +
      " healthy=" +
      empty.healthy_count().to_string(),
    )
    let missing_ok = empty.instance_count() == 0 && empty.healthy_count() == 0
    let _ = naming.deregister_instance(key_a, first) catch { _ => false }
    let _ = naming.deregister_instance(key_b, second) catch { _ => false }
    let gone = wait_detail(naming, key_a, d => d.instance_count() == 0)
    log("AFTER_DEREGISTER instances=" + gone.instance_count().to_string())
    let ok = listed_ok &&
      paging_ok &&
      detail_ok &&
      missing_ok &&
      gone.instance_count() == 0
    client.close()
    log(if ok { "RESULT: PASS" } else { "RESULT: FAIL" })
    // The frame-reader task stays parked on the socket after `close`, so let
    // the group return without waiting for the server to drop the connection.
    group.return_immediately(())
  })
}
