///|
/// Callback-style config listening against a **real** Nacos server.
///
/// Subscribes a plain function to one key and walks it through the full life
/// cycle: the initial value, two updates, a delete, and removal. A callback
/// never sees the push itself — the push carries only the key, so the callback
/// is handed the value the client re-read after being notified.
///
/// ```
/// startup.cmd -m standalone          # in the Nacos distribution
/// timeout 60 moon run cmd/listener
/// ```
///
/// Prints `RESULT: PASS` when every step landed within its deadline; the script
/// `scripts/e2e_listener.sh` drives the external-edit variant (a config changed
/// with `curl`, not by this client).
async fn main {
  let server = "127.0.0.1:8848"
  let key = @moon-nacos-client.ConfigKey::new("listener-demo.yaml")
  @async.with_task_group(group => {
    let client = @moon-nacos-client.NacosClient::connect(
      group,
      server_addr=server,
    ) catch {
      err => {
        eprintln("connect : FAILED — " + err.to_string())
        return
      }
    }
    eprintln("connect : ok, " + client.server_addr())
    let config = client.config()
    let events : Ref[Array[String]] = Ref([])
    let listener : @moon-nacos-client.ConfigListener = (changed, value) => {
      let text = match value {
        Some(current) => changed.data_id + "=" + current.content
        None => changed.data_id + "=<deleted>"
      }
      events.val.push(text)
      eprintln("callback : " + text)
    }
    // Seed a value first so the initial delivery has something to hand over.
    let seeded = config.publish_config(key, "v1") catch { _ => false }
    if !seeded {
      eprintln("publish  : FAILED — v1 rejected")
      return
    }
    wait_for_content(config, key, "v1")
    let added : Result[Unit, @moon-nacos-client.NacosError] = Ok(
      config.add_listener(key, listener),
    ) catch {
      err => Err(err)
    }
    match added {
      Ok(_) => eprintln("listen   : callback registered")
      Err(err) => {
        eprintln("listen   : FAILED — " + err.to_string())
        return
      }
    }
    let mut ok = wait_for_event(events, key.data_id + "=v1")
    let _ = config.publish_config(key, "v2") catch { _ => false }
    ok = wait_for_event(events, key.data_id + "=v2") && ok
    let _ = config.publish_config(key, "v3") catch { _ => false }
    ok = wait_for_event(events, key.data_id + "=v3") && ok
    let _ = config.remove_config(key) catch { _ => false }
    ok = wait_for_event(events, key.data_id + "=<deleted>") && ok
    let removed : Bool = config.remove_listener(key) catch { _ => false }
    eprintln(
      "remove   : " +
      (if removed { "ok" } else { "FAILED — not registered" }) +
      ", listener_count=" +
      config.listener_count().to_string(),
    )
    ok = ok && removed && config.listener_count() == 0
    client.close()
    eprintln(if ok { "RESULT: PASS" } else { "RESULT: FAIL" })
  })
}

///|
/// Wait until the config reads back as `expected`. A publish returns before the
/// server's memory cache has refreshed, so a read right after it can still see
/// the previous value.
async fn wait_for_content(
  config : @moon-nacos-client.ConfigClient,
  key : @moon-nacos-client.ConfigKey,
  expected : String,
) -> Unit {
  for _ in 0..<50 {
    let value = config.get_config(key) catch { _ => None }
    match value {
      Some(current) => if current.content == expected { return }
      None => ()
    }
    @async.sleep(100)
  }
  eprintln("read     : FAILED — never saw " + expected)
}

///|
/// Wait until the callback has delivered `expected`, or report the miss.
async fn wait_for_event(events : Ref[Array[String]], expected : String) -> Bool {
  for _ in 0..<50 {
    for entry in events.val {
      if entry == expected {
        eprintln("delivered: " + expected)
        return true
      }
    }
    @async.sleep(100)
  }
  eprintln("delivered: MISSING " + expected)
  false
}
