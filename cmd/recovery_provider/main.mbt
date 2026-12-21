// Register once, then stay silent.
//
// Pair with `cmd/recovery_observer` in a *separate process*. After Nacos is
// killed and restarted, the observer must see this instance again without
// anything calling `replay_all` from this process. The old lazy `restore`
// passed the single-process example because that example queried discovery in
// a loop, which replayed the registration as a side effect; a real service
// process never does that.

///|
fn log(line : String) -> Unit {
  eprintln("[provider] " + line)
}

///|
async fn main {
  let service = @moon-nacos-client.ServiceKey::new("recovery-audit")
  let instance = @moon-nacos-client.Instance::new("127.0.0.1", 19099)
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
    let naming = client.naming()
    let ok = naming.register_instance(service, instance) catch {
      err => {
        log("register failed: " + err.to_string())
        client.close()
        return
      }
    }
    log(
      "registered " +
      instance.to_string() +
      " ok=" +
      ok.to_string() +
      " generation=" +
      client.generation().to_string(),
    )
    // Only transport-level health reads from here on. Neither of these can
    // trigger the naming replay: they are not naming operations.
    let mut last_generation = client.generation()
    while true {
      @async.sleep(1000)
      let generation = client.generation()
      if generation != last_generation {
        log(
          "generation " +
          last_generation.to_string() +
          " -> " +
          generation.to_string() +
          ", replay_failures=" +
          client.replay_failures().to_string(),
        )
        last_generation = generation
      }
    }
  })
}
