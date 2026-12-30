// Token-refresh audit. Connects to a Nacos that requires authentication with a
// deliberately short token TTL and keeps issuing requests for longer than the
// token lives, so an unrefreshed token would show up as a burst of failures.
//
// Used by `scripts/e2e_auth.sh`. The script reads the listened config from the
// outside after the first token has expired; a `CALLBACK` line proves the push
// stream still delivers, and `RESULT: PASS` requires zero failed requests.

///|
const SERVER : String = "127.0.0.1:8848"

///|
const GROUP : String = "AUTH_GROUP"

///|
const USER : String = "nacos"

///|
const PASS : String = "devpass123"

///|
const RUN_SECONDS : Int32 = 40

///|
fn log(line : String) -> Unit {
  eprintln("[auth-refresh] " + line)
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
  let service = @moon-nacos-client.ServiceKey::new("auth-svc").with_group(GROUP)
  let watched = @moon-nacos-client.ServiceKey::new("auth-watch").with_group(
    GROUP,
  )
  let instance = @moon-nacos-client.Instance::new("127.0.0.1", 19301)
  let cfg = @moon-nacos-client.ConfigKey::new("auth.yaml").with_group(GROUP)
  @async.with_task_group(group => {
    let client = @moon-nacos-client.NacosClient::connect(
      group,
      server_addr=SERVER,
      username=USER,
      password=PASS,
    ) catch {
      err => {
        log("CONNECT-FAILED " + err.to_string())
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
    let setup_failed = match (registered, subscribed, added) {
      (Ok(_), Ok(_), Ok(_)) => false
      _ => true
    }
    if setup_failed {
      let which = match (registered, subscribed, added) {
        (Err(err), _, _) => "register=" + err.to_string()
        (_, Err(err), _) => "subscribe=" + err.to_string()
        (_, _, Err(err)) => "listener=" + err.to_string()
        _ => ""
      }
      log("SETUP-FAILED " + which)
      client.close()
      return
    }
    let gen = client.generation()
    log("READY gen=" + gen.to_string())
    let config_ok = Ref(0)
    let naming_ok = Ref(0)
    let query_err = Ref(0)
    let last_err = Ref("")
    for _i in 0..<RUN_SECONDS {
      @async.sleep(1000)
      let read : Result[Unit, @moon-nacos-client.NacosError] = Ok(
        probe_config(config, cfg),
      ) catch {
        err => Err(err)
      }
      match read {
        Ok(_) => config_ok.val = config_ok.val + 1
        Err(err) => {
          query_err.val = query_err.val + 1
          last_err.val = err.to_string()
        }
      }
      let query : Result[Unit, @moon-nacos-client.NacosError] = Ok(
        probe_naming(naming, watched),
      ) catch {
        err => Err(err)
      }
      match query {
        Ok(_) => naming_ok.val = naming_ok.val + 1
        Err(err) => {
          query_err.val = query_err.val + 1
          last_err.val = err.to_string()
        }
      }
      log(
        "STATUS gen=" +
        client.generation().to_string() +
        " config_ok=" +
        config_ok.val.to_string() +
        " naming_ok=" +
        naming_ok.val.to_string() +
        " query_err=" +
        query_err.val.to_string() +
        " callbacks=" +
        cb_count.val.to_string() +
        " last_err=" +
        last_err.val,
      )
    }
    let passed = query_err.val == 0 &&
      config_ok.val >= RUN_SECONDS &&
      naming_ok.val >= RUN_SECONDS &&
      client.generation() == gen &&
      cb_count.val >= 1
    if passed {
      log(
        "RESULT: PASS config_ok=" +
        config_ok.val.to_string() +
        " naming_ok=" +
        naming_ok.val.to_string() +
        " callbacks=" +
        cb_count.val.to_string(),
      )
    } else {
      log(
        "RESULT: FAIL query_err=" +
        query_err.val.to_string() +
        " config_ok=" +
        config_ok.val.to_string() +
        " naming_ok=" +
        naming_ok.val.to_string() +
        " callbacks=" +
        cb_count.val.to_string() +
        " last_err=" +
        last_err.val,
      )
    }
  })
}
