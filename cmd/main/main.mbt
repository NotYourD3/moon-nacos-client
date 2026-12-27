///|
/// The smallest end-to-end example: connect once, read and watch one config,
/// register one instance, see it in discovery, then clean up.
///
/// Against a live Nacos 2.4.3 (standalone):
///
/// ```bash
/// startup.cmd -m standalone
/// timeout 60 moon run cmd/main
/// ```
///
/// `timeout` is needed only because the client's socket reader cannot be woken
/// early by `close()` — see `docs/DESIGN.md` §9.1. The code itself is the
/// pattern a real application uses: one `NacosClient` shared by the config and
/// naming halves.
async fn main {
  let server = "127.0.0.1:8848"
  let key = @moon-nacos-client.ConfigKey::new("application.yaml")
  let service = @moon-nacos-client.ServiceKey::new("quickstart")
  let instance = @moon-nacos-client.Instance::new("127.0.0.1", 18080)
  @async.with_task_group(group => {
    let client = @moon-nacos-client.NacosClient::connect(
      group,
      server_addr=server,
    ) catch {
      err => {
        eprintln("[quickstart] connect failed: " + err.to_string())
        return
      }
    }
    eprintln(
      "[quickstart] connected to " +
      client.server_addr() +
      ", generation=" +
      client.generation().to_string(),
    )

    // --- Config centre ---
    let config = client.config()
    match config.get_config(key) {
      Some(value) => eprintln("[quickstart] config content:\n" + value.content)
      None => eprintln("[quickstart] config " + key.to_string() + " is not set")
    }
    let stale = config.subscribe(key) catch {
      err => {
        eprintln("[quickstart] subscribe failed: " + err.to_string())
        []
      }
    }
    for changed in stale {
      eprintln("[quickstart] subscribed, needs a read: " + changed.to_string())
    }

    // --- Service discovery ---
    let naming = client.naming()
    let registered = naming.register_instance(service, instance) catch {
      err => {
        eprintln("[quickstart] register failed: " + err.to_string())
        false
      }
    }
    eprintln(
      "[quickstart] registered " +
      instance.to_string() +
      " -> " +
      registered.to_string(),
    )
    let found = naming.get_all_instances(service) catch { _ => [] }
    eprintln(
      "[quickstart] discovery now sees " +
      found.length().to_string() +
      " instance(s)",
    )
    let _ = naming.deregister_instance(service, instance) catch { _ => false }
    eprintln("[quickstart] deregistered " + instance.to_string())

    client.close()
  })
}
