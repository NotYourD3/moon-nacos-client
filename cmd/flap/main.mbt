// Restart-under-traffic audit. Keeps registering, watching and reading while
// Nacos is killed and restarted several times, so reconnect races meet live
// requests instead of an idle connection.
//
// Used by `scripts/e2e_flap.sh`. A `CALLBACK` line must arrive for each edit
// published by the script; `STATUS` lines show how many reads succeed/fail and
// that the recovery loop rebuilt the registration every time.

///|
const SERVER : String = "127.0.0.1:8848"

///|
const GROUP : String = "FLAP_GROUP"

///|
fn log(line : String) -> Unit {
  eprintln("[flap] " + line)
}

///|
async fn probe_config(
  config : @moon-nacos-client.ConfigClient,
  key : @moon-nacos-client.ConfigKey,
) -> Unit raise @moon-nacos-client.NacosError {
  let _ = config.get_config(key)
}

///|
async fn probe_naming(
  naming : @moon-nacos-client.NamingClient,
  key : @moon-nacos-client.ServiceKey,
) -> Unit raise @moon-nacos-client.NacosError {
  let _ = naming.get_all_instances(key)
}

///|
async fn main {
  let service = @moon-nacos-client.ServiceKey::new("flap-svc").with_group(GROUP)
  let watched = @moon-nacos-client.ServiceKey::new("flap-watch").with_group(
    GROUP,
  )
  let instance = @moon-nacos-client.Instance::new("127.0.0.1", 19101)
  let cfg = @moon-nacos-client.ConfigKey::new("flap.yaml").with_group(GROUP)
  @async.with_task_group(group => {
    let client = @moon-nacos-client.NacosClient::connect(
      group,
      server_addr=SERVER,
    ) catch {
      err => {
        log("connect failed: " + err.to_string())
        return
      }
    }
    let naming = client.naming()
    let config = client.config()
    let cb_count = Ref(0)
    let listener : @moon-nacos-client.ConfigListener = (changed, value) => {
      cb_count.val = cb_count.val + 1
      let text = match value {
        Some(current) => current.content
        None => "<deleted>"
      }
      log(
        "CALLBACK " +
        changed.data_id +
        "=" +
        text +
        " gen=" +
        client.generation().to_string(),
      )
    }
    let registered : Result[Bool, @moon-nacos-client.NacosError] = Ok(
      naming.register_instance(service, instance),
    ) catch {
      err => Err(err)
    }
    let subscribed : Result[
      Array[@moon-nacos-client.Instance],
      @moon-nacos-client.NacosError,
    ] = Ok(naming.subscribe(watched)) catch { err => Err(err) }
    let added : Result[Unit, @moon-nacos-client.NacosError] = Ok(
      config.add_listener(cfg, listener),
    ) catch {
      err => Err(err)
    }
    let setup_ok = match (registered, subscribed, added) {
      (Ok(_), Ok(_), Ok(_)) => true
      _ => false
    }
    if !setup_ok {
      let which = match (registered, subscribed) {
        (Err(_), _) => "register"
        (_, Err(_)) => "subscribe"
        _ => "listener"
      }
      log("SETUP-FAILED step=" + which)
      client.close()
      return
    }
    let reads_ok = Ref(0)
    let reads_err = Ref(0)
    let naming_ok = Ref(0)
    let naming_err = Ref(0)
    let _ = group.spawn(
      () => {
        while !client.is_closed() {
          let read : Result[Unit, @moon-nacos-client.NacosError] = Ok(
            probe_config(config, cfg),
          ) catch {
            err => Err(err)
          }
          match read {
            Ok(_) => reads_ok.val = reads_ok.val + 1
            Err(_) => reads_err.val = reads_err.val + 1
          }
          let query : Result[Unit, @moon-nacos-client.NacosError] = Ok(
            probe_naming(naming, watched),
          ) catch {
            err => Err(err)
          }
          match query {
            Ok(_) => naming_ok.val = naming_ok.val + 1
            Err(_) => naming_err.val = naming_err.val + 1
          }
          @async.sleep(200)
        }
      },
      no_wait=true,
    )
    let mut last_generation = client.generation()
    log("READY gen=" + last_generation.to_string())
    while !client.is_closed() {
      @async.sleep(1000)
      let generation = client.generation()
      if generation != last_generation {
        log(
          "GENERATION " +
          last_generation.to_string() +
          " -> " +
          generation.to_string() +
          " replay_failures=" +
          client.replay_failures().to_string(),
        )
        last_generation = generation
      }
      log(
        "STATUS gen=" +
        generation.to_string() +
        " reads_ok=" +
        reads_ok.val.to_string() +
        " reads_err=" +
        reads_err.val.to_string() +
        " naming_ok=" +
        naming_ok.val.to_string() +
        " naming_err=" +
        naming_err.val.to_string() +
        " callbacks=" +
        cb_count.val.to_string() +
        " regs=" +
        client.naming().registration_count().to_string() +
        " subs=" +
        client.naming().subscription_count().to_string() +
        " listeners=" +
        client.config().listener_count().to_string(),
      )
    }
  })
}
