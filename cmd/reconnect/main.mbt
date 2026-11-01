// A client that is expected to survive the server going away.
//
// Run it, kill Nacos, bring it back, and watch stderr. The checks, in order:
//
//   1. the link drops and `is_connected()` turns false without the process
//      exiting or any request hanging forever;
//   2. the client reconnects on its own, with no call from this program;
//   3. `generation()` rises, which is how everything above knows the
//      server-side state is gone;
//   4. the config subscription still works — a change made *after* the
//      reconnect still arrives as a push, which is the only proof that the
//      client re-registered rather than silently listening to nothing.

///|
fn log(line : String) -> Unit {
  eprintln("[reconnect] " + line)
}

///|
/// Read a config, folding "not there" and "could not ask" into `None`.
///
/// Only for the setup phase below, where both call for the same retry. A real
/// caller must tell them apart — see `ConfigClient::get_config`.
async fn read_or_none(
  config : @moon-nacos-client.ConfigClient,
  key : @moon-nacos-client.ConfigKey,
) -> @moon-nacos-client.ConfigValue? {
  let value = config.get_config(key) catch { _ => return None }
  value
}

///|
async fn publish(
  config : @moon-nacos-client.ConfigClient,
  key : @moon-nacos-client.ConfigKey,
  content : String,
) -> Bool {
  config.publish_config(key, content) catch {
    _ => false
  }
}

///|
async fn subscribe(
  config : @moon-nacos-client.ConfigClient,
  key : @moon-nacos-client.ConfigKey,
) -> Bool {
  let attempt : Array[@moon-nacos-client.ConfigKey]? = Some(
    config.subscribe(key),
  ) catch {
    _ => None
  }
  match attempt {
    Some(keys) => {
      log("subscribed, " + keys.length().to_string() + " key(s) behind")
      true
    }
    None => false
  }
}

///|
async fn main {
  let key = @moon-nacos-client.ConfigKey::new("reconnect-demo.yaml")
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
    let config = client.config()
    log("connected, generation=" + client.generation().to_string())
    if publish(config, key, "phase=before-outage\n") {
      log("published " + key.to_string())
    } else {
      log("publish failed")
    }
    // Nacos dumps asynchronously: a read straight after a write can still miss.
    let mut waited = 0
    let mut subscribed = false
    while waited < 8000 && !subscribed {
      match read_or_none(config, key) {
        Some(_) => subscribed = subscribe(config, key)
        None => ()
      }
      if !subscribed {
        @async.sleep(200)
        waited = waited + 200
      }
    }
    if !subscribed {
      log("could not reach a readable state, aborting")
      client.close()
      return
    }
    // A watcher task so the outage is visible while the main loop is parked in
    // `next_change`, which is where a client spends almost all of its time.
    let watcher = group.spawn(
      () => {
        let mut connected = true
        let mut generation = client.generation()
        while !client.is_closed() {
          @async.sleep(500)
          let now_connected = client.is_connected()
          if connected && !now_connected {
            log("link lost (generation still " + generation.to_string() + ")")
          } else if !connected && now_connected {
            log("link restored on " + client.server_addr())
          }
          connected = now_connected
          let now_generation = client.generation()
          if now_generation != generation {
            log(
              "generation " +
              generation.to_string() +
              " -> " +
              now_generation.to_string() +
              ", server=" +
              client.server_addr(),
            )
            generation = now_generation
          }
        }
      },
      no_wait=true,
    )
    let started = @async.now()
    let mut seen = 0
    while @async.now() - started < 360000 {
      let change = config.next_change(1000) catch { _ => None }
      match change {
        Some(changed) => {
          seen = seen + 1
          let text = match read_or_none(config, changed) {
            Some(found) => found.content.trim().to_owned()
            None => "<gone>"
          }
          log(
            "change #" +
            seen.to_string() +
            " " +
            changed.to_string() +
            " -> " +
            text,
          )
        }
        // A failed poll during an outage is expected: the request had nowhere
        // to go. It must not end the run, which is the whole point.
        None => ()
      }
    }
    watcher.cancel()
    log("done, " + seen.to_string() + " change(s) seen")
    client.close()
  })
}
