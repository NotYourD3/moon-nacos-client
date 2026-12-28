// Persistent-instance audit CLI.
//
// A persistent instance (`ephemeral = false`) is stored by the server in its
// persistent store through `PersistentInstanceRequest`, not under the gRPC
// connection. That changes everything the ephemeral path relies on:
//
//   - closing the client must NOT remove it;
//   - it needs no client heartbeat, so waiting past the ephemeral timeout must
//     not expire it;
//   - a second, independent process must discover it without any replay;
//   - the server health-checks it by TCP against the port it advertises;
//   - deregistration must use the persistent path or it silently does nothing.
//
// Modes, run as separate processes:
//
//   moon run cmd/persistent -- serve      # register + listen on 19077, run on
//   moon run cmd/persistent -- register   # register, then exit
//   moon run cmd/persistent -- query      # independent discovery check
//   moon run cmd/persistent -- deregister # remove it, then exit
//
// `serve` keeps a real TCP listener on the advertised port so the server's
// persistent-instance health check succeeds; the one-shot modes are for scripted
// audits. `scripts/e2e_persistent.sh` drives all of it against a live Nacos 2.x.

///|
const SERVER : String = "127.0.0.1:8848"

///|
const SERVICE : String = "persistent-audit"

///|
const IP : String = "127.0.0.1"

///|
const PORT : Int32 = 19077

///|
fn log(line : String) -> Unit {
  eprintln("[persistent] " + line)
}

///|
/// One instance in a single line: endpoint, and the fields this audit is about.
fn describe(instance : @moon-nacos-client.Instance) -> String {
  instance.to_string() +
  " ephemeral=" +
  instance.ephemeral.to_string() +
  " healthy=" +
  instance.healthy.to_string() +
  " enabled=" +
  instance.enabled.to_string() +
  " weight=" +
  instance.weight.to_string()
}

///|
fn describe_all(instances : Array[@moon-nacos-client.Instance]) -> String {
  let mut out = instances.length().to_string() + " instance(s)"
  for instance in instances {
    out += "; " + describe(instance)
  }
  out
}

///|
/// The entry for `ip:port` in a query result, if the server returned it.
fn endpoint_of(
  instances : Array[@moon-nacos-client.Instance],
  ip : String,
  port : Int32,
) -> @moon-nacos-client.Instance? {
  for instance in instances {
    if instance.ip == ip && instance.port == port {
      return Some(instance)
    }
  }
  None
}

///|
fn has_endpoint(instances : Array[@moon-nacos-client.Instance]) -> Bool {
  match endpoint_of(instances, IP, PORT) {
    Some(_) => true
    None => false
  }
}

///|
fn endpoint_is_persistent(
  instances : Array[@moon-nacos-client.Instance],
) -> Bool {
  match endpoint_of(instances, IP, PORT) {
    Some(current) => !current.ephemeral
    None => false
  }
}

///|
async fn snapshot(
  naming : @moon-nacos-client.NamingClient,
  key : @moon-nacos-client.ServiceKey,
) -> Array[@moon-nacos-client.Instance] {
  naming.get_all_instances(key) catch {
    _ => []
  }
}

///|
/// Poll the server until `accept` holds or the window ends; return the last
/// snapshot either way.
///
/// A write is confirmed before the server's read path has necessarily caught
/// up: a query issued in the same millisecond as a register or a deregister can
/// still show the previous state. Polling is what turns that normal propagation
/// delay into a stable answer.
async fn wait_until(
  naming : @moon-nacos-client.NamingClient,
  key : @moon-nacos-client.ServiceKey,
  accept : (Array[@moon-nacos-client.Instance]) -> Bool,
) -> Array[@moon-nacos-client.Instance] {
  let mut found = snapshot(naming, key)
  for _ in 0..<50 {
    if accept(found) {
      return found
    }
    @async.sleep(100)
    found = snapshot(naming, key)
  }
  found
}

///|
async fn main {
  let args = @env.args()
  let mode = if args.length() > 1 { args[1] } else { "register" }
  let key = @moon-nacos-client.ServiceKey::new(SERVICE)
  let instance = @moon-nacos-client.Instance::new(IP, PORT)
    .with_ephemeral(false)
    .with_metadata(Map([("origin", "persistent-audit")]))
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
    let mut ok = false
    if mode == "register" || mode == "serve" {
      let registered = naming.register_instance(key, instance) catch {
        err => {
          log("register failed: " + err.to_string())
          false
        }
      }
      let found = wait_until(naming, key, has_endpoint)
      log("register: " + instance.to_string() + " ok=" + registered.to_string())
      log("OBSERVED " + describe_all(found))
      ok = registered && endpoint_is_persistent(found)
      if mode == "serve" {
        if !ok {
          log("RESULT: FAIL")
          group.return_immediately(())
          return
        }
        let addr = @socket.Addr::parse("127.0.0.1:" + PORT.to_string()) catch {
          _ => {
            log("bad listen address")
            log("RESULT: FAIL")
            group.return_immediately(())
            return
          }
        }
        let listener = @socket.TcpServer(addr) catch {
          err => {
            log("listen failed: " + err.to_string())
            log("RESULT: FAIL")
            group.return_immediately(())
            return
          }
        }
        log(
          "SERVING " +
          IP +
          ":" +
          PORT.to_string() +
          " (kill to simulate a crash)",
        )
        // The server's persistent-instance health check is a TCP connect to
        // this port. Accept and close at once: a connect is all it needs.
        while true {
          let (conn, _) = listener.accept() catch {
            err => {
              log("accept failed: " + err.to_string())
              break
            }
          }
          conn.close()
        }
      }
    } else if mode == "deregister" {
      let removed = naming.deregister_instance(key, instance) catch {
        err => {
          log("deregister failed: " + err.to_string())
          false
        }
      }
      let found = wait_until(naming, key, instances => !has_endpoint(instances))
      log(
        "deregister: " +
        instance.to_string() +
        " ok=" +
        removed.to_string() +
        ", remaining=" +
        found.length().to_string(),
      )
      ok = removed && found.length() == 0
    } else if mode == "query" {
      let found = snapshot(naming, key)
      log("OBSERVED " + describe_all(found))
      // `query` succeeds as a query; whether the instance is still there is
      // what the script asserts on the OBSERVED line.
      ok = true
    } else {
      log(
        "unknown mode \"" +
        mode +
        "\" (expected serve, register, query, deregister)",
      )
    }
    client.close()
    log(if ok { "RESULT: PASS" } else { "RESULT: FAIL" })
    group.return_immediately(())
  })
}
