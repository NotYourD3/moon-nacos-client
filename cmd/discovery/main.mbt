// Service discovery against a live Nacos, start to finish.
//
// Nacos 2.x keys registrations by *connection*, not by endpoint. `AbstractClient`
// keeps a `ConcurrentHashMap<Service, InstancePublishInfo>`, so one client can
// publish only one instance per service: registering a second one from the same
// connection overwrites the first, and removing it empties the service. To show
// a two-instance service, this example opens two connections — a subscriber
// that registers the first instance, and a peer that registers the second.
//
// The other thing a live server does is **not** deliver one push per operation.
// Subscribing produces a notification of its own, and the server merges and
// delays push tasks (the `naming-push.log` shows ~500ms). So the example waits
// for the *state* it expects rather than assuming the first push after a write
// is that write's notification, and prints every push it sees on the way.
//
//   1. register the first instance and query the service back;
//   2. subscribe, and get the current list as the subscription's initial value;
//   3. the peer registers a second instance — a two-instance list arrives;
//   4. the peer deregisters it — the list goes back to one;
//   5. keep listening, so an instance registered elsewhere shows up too.
//
// Run against a live server:
//
//   timeout 90 moon run cmd/discovery
//
// Nothing here re-registers by hand: `restore` does that when it notices the
// connection was rebuilt. Killing the server mid-run is therefore also worth
// trying — the instances should come back on their own.

///|
fn log(line : String) -> Unit {
  eprintln("[discovery] " + line)
}

///|
fn render(instances : Array[@moon-nacos-client.Instance]) -> String {
  let mut out = instances.length().to_string() + " instance(s):"
  for instance in instances {
    out += " " + instance.to_string()
  }
  out
}

///|
fn describe(change : @moon-nacos-client.ServiceChange) -> String {
  change.key.to_string() +
  " -> " +
  render(change.instances) +
  (if change.empty_push_ignored { " [empty push ignored]" } else { "" })
}

///|
/// Read pushes until a list of `target` instances turns up, or the window ends.
///
/// Returns whether the expected state was seen. A fixed "one write, one push"
/// assumption is wrong on a live server; waiting for the state is what makes
/// this example a check rather than a demo that only prints.
async fn wait_for(
  naming : @moon-nacos-client.NamingClient,
  target : Int32,
  window_ms : Int32,
) -> Bool noraise {
  let started = @async.now()
  while @async.now() - started < window_ms.to_int64() {
    let next = naming.next_instance_change(1000) catch { _ => None }
    match next {
      Some(change) => {
        log("push " + describe(change))
        if change.instances.length() == target {
          return true
        }
      }
      None => ()
    }
  }
  false
}

///|
async fn main {
  let service = @moon-nacos-client.ServiceKey::new("demo-service")
  let first = @moon-nacos-client.Instance::new("127.0.0.1", 19080)
  let second = @moon-nacos-client.Instance::new("127.0.0.1", 19081)
  @async.with_task_group(group => {
    let client = @moon-nacos-client.NacosClient::connect(
      group,
      server_addr="127.0.0.1:8848",
    ) catch {
      err => {
        log("connect failed: " + err.to_string())
        return
      }
    }
    // A separate connection: a second client id is what lets the server hold
    // two instances of one service at once.
    let peer = @moon-nacos-client.NacosClient::connect(
      group,
      server_addr="127.0.0.1:8848",
    ) catch {
      err => {
        log("peer connect failed: " + err.to_string())
        client.close()
        return
      }
    }
    let naming = client.naming()
    log("connected, generation=" + client.generation().to_string())
    // 1. Register, then ask the server what it has — the two are separate
    // requests, and "register returned true" alone does not prove the instance
    // is discoverable.
    let registered = naming.register_instance(service, first) catch {
      err => {
        log("register failed: " + err.to_string())
        client.close()
        peer.close()
        return
      }
    }
    log("register " + first.to_string() + " -> " + registered.to_string())
    let listed = naming.get_all_instances(service) catch {
      err => {
        log("query failed: " + err.to_string())
        client.close()
        peer.close()
        return
      }
    }
    log("query " + service.to_string() + " -> " + render(listed))
    // 2. Subscribe. The array it returns is the initial value; ignoring it is
    // how a subscriber ends up waiting for a change that already happened.
    let initial = naming.subscribe(service) catch {
      err => {
        log("subscribe failed: " + err.to_string())
        client.close()
        peer.close()
        return
      }
    }
    log("subscribe -> " + render(initial))
    @async.sleep(1000)
    // 3. The peer adds an instance. Both instances must show up in a push.
    let added = peer.naming().register_instance(service, second) catch {
        err => {
          log("peer register failed: " + err.to_string())
          false
        }
      }
    log("peer register " + second.to_string() + " -> " + added.to_string())
    let saw_two = wait_for(naming, 2, 6000)
    log("two-instance list " + (if saw_two { "seen" } else { "NOT seen" }))
    // 4. The peer removes it again. A query is the independent check: the
    // pushed list and the server's answer have to agree.
    @async.sleep(1000)
    let removed = peer.naming().deregister_instance(service, second) catch {
        err => {
          log("peer deregister failed: " + err.to_string())
          false
        }
      }
    log("peer deregister " + second.to_string() + " -> " + removed.to_string())
    let saw_one = wait_for(naming, 1, 6000)
    let remaining = naming.get_all_instances(service) catch { _ => [] }
    log(
      "one-instance list " +
      (if saw_one { "seen" } else { "NOT seen" }) +
      ", query -> " +
      render(remaining),
    )
    // 5. Keep listening: anything registered elsewhere shows up here.
    log("listening for 10s — register an instance from the console to see it")
    let started = @async.now()
    while @async.now() - started < 10000 {
      let next = naming.next_instance_change(1000) catch { _ => None }
      match next {
        Some(change) => log("push " + describe(change))
        None => ()
      }
    }
    let _ = naming.deregister_instance(service, first) catch { _ => false }
    log("done")
    client.close()
    peer.close()
  })
}
