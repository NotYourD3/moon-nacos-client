// Prove that naming state survives a server restart.
//
// Run this against a live Nacos, stop the server while it is running, then
// start it again. Nothing here re-registers by hand: the client's recovery task
// watches for a rebuilt link and replays registrations and subscriptions on
// its own. The lazy `restore` in this loop is only a backstop.
//
// For the stricter two-process check (a provider that never calls the naming
// API again, observed by a separate process), see `scripts/e2e_recovery.sh`.
//
// What a healthy run looks like:
//
//   connected, generation=1, instances=1, subscriptions=1
//   link lost
//   generation 1 -> 2
//   instances=1                      <- the ephemeral instance came back
//   push ... 2 instance(s)            <- the subscription came back too
//
// The second connection exists so a change can be made *after* the restart.
// Nacos 2.x keys registrations by connection, so one client cannot publish two
// instances of the same service; see `cmd/discovery` for the same constraint.
//
//   timeout 120 moon run cmd/naming_reconnect

///|
fn log(line : String) -> Unit {
  eprintln("[naming-reconnect] " + line)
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
async fn main {
  let service = @moon-nacos-client.ServiceKey::new("reconnect-demo")
  let first = @moon-nacos-client.Instance::new("127.0.0.1", 19090)
  let second = @moon-nacos-client.Instance::new("127.0.0.1", 19091)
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
    let registered = naming.register_instance(service, first) catch {
      err => {
        log("register failed: " + err.to_string())
        client.close()
        peer.close()
        return
      }
    }
    let initial = naming.subscribe(service) catch {
      err => {
        log("subscribe failed: " + err.to_string())
        client.close()
        peer.close()
        return
      }
    }
    log(
      "connected, generation=" +
      client.generation().to_string() +
      ", registered=" +
      registered.to_string() +
      ", initial -> " +
      render(initial),
    )
    log("stop Nacos now, then start it again; watching for 90s")
    let mut last_generation = client.generation()
    let mut last_connected = client.is_connected()
    let mut last_count : Int32 = -1
    let mut replay_triggered = false
    let started = @async.now()
    while @async.now() - started < 90000 {
      let generation = client.generation()
      if generation != last_generation {
        log(
          "generation " +
          last_generation.to_string() +
          " -> " +
          generation.to_string(),
        )
        last_generation = generation
      }
      let connected = client.is_connected()
      if connected != last_connected {
        log(if connected { "link restored" } else { "link lost" })
        last_connected = connected
      }
      // One deliberate change after the rebuild. If the subscription had not
      // been replayed, nothing would arrive here.
      if generation > 1 && !replay_triggered && connected {
        replay_triggered = true
        @async.sleep(3000)
        let added = peer.naming().register_instance(service, second) catch {
            _ => false
          }
        log(
          "peer registered " + second.to_string() + " -> " + added.to_string(),
        )
      }
      // `next_instance_change` also runs `restore` as a lazy backstop. The
      // background recovery task normally got there first.
      let next = naming.next_instance_change(200) catch { _ => None }
      match next {
        Some(change) =>
          log(
            "push " +
            change.key.to_string() +
            " -> " +
            render(change.instances) +
            (if change.empty_push_ignored {
              " [empty push ignored]"
            } else {
              ""
            }),
          )
        None => ()
      }
      let listed = naming.get_all_instances(service) catch { _ => [] }
      if listed.length() != last_count {
        last_count = listed.length()
        log(
          "instances=" +
          last_count.to_string() +
          ", registrations=" +
          naming.registration_count().to_string() +
          ", subscriptions=" +
          naming.subscription_count().to_string() +
          ", failures=" +
          client.consecutive_failures().to_string(),
        )
      }
      @async.sleep(800)
    }
    let _ = naming.deregister_instance(service, first) catch { _ => false }
    let _ = peer.naming().deregister_instance(service, second) catch {
        _ => false
      }
    log("done")
    client.close()
    peer.close()
  })
}
