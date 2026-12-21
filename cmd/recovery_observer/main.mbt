// Independent discovery client: polls the service the provider registered.
//
// A line `OBSERVED n` with n >= 1 before and after a Nacos restart is the
// acceptance criterion. The provider process must not call any naming API
// between the two observations — that is the whole point of the audit.

///|
fn log(line : String) -> Unit {
  eprintln("[observer] " + line)
}

///|
async fn main {
  let service = @moon-nacos-client.ServiceKey::new("recovery-audit")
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
    while true {
      let instances = naming.get_all_instances(service) catch { _ => [] }
      log("OBSERVED " + instances.length().to_string())
      @async.sleep(2000)
    }
  })
}
