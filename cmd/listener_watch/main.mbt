///|
/// A callback listener that keeps running while the server is restarted.
///
/// Used by `scripts/e2e_listener.sh`: the script starts this process, edits the
/// config from outside (via the HTTP API), kills Nacos, starts it again and
/// edits the config once more. A working client prints a `CALLBACK` line for
/// each edit without the process being touched — including the one after the
/// restart, because the subscription is restored on reconnect just like a
/// registration is.
///
/// `READY` and `GENERATION` lines exist so the script can synchronise on the
/// observable state instead of sleeping blindly.
async fn main {
  let key = @moon-nacos-client.ConfigKey::new("listener-watch.yaml")
  @async.with_task_group(group => {
    let client = @moon-nacos-client.NacosClient::connect(
      group,
      server_addr="127.0.0.1:8848",
    ) catch {
      err => {
        eprintln("connect : FAILED — " + err.to_string())
        return
      }
    }
    let config = client.config()
    let listener : @moon-nacos-client.ConfigListener = (changed, value) => {
      let text = match value {
        Some(current) => changed.data_id + "=" + current.content
        None => changed.data_id + "=<deleted>"
      }
      eprintln(
        "CALLBACK " + text + " generation=" + client.generation().to_string(),
      )
    }
    let added : Result[Unit, @moon-nacos-client.NacosError] = Ok(
      config.add_listener(key, listener),
    ) catch {
      err => Err(err)
    }
    match added {
      Ok(_) => eprintln("READY generation=" + client.generation().to_string())
      Err(err) => {
        eprintln("listen : FAILED — " + err.to_string())
        return
      }
    }
    let mut last_generation = client.generation()
    for _ in 0..<240 {
      @async.sleep(500)
      let generation = client.generation()
      if generation != last_generation {
        eprintln(
          "GENERATION " +
          last_generation.to_string() +
          " -> " +
          generation.to_string(),
        )
        last_generation = generation
      }
    }
    client.close()
  })
}
