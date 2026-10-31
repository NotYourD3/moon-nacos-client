///|
/// A complete config-centre round trip against a **real** Nacos server.
///
/// Write a config, read it back, watch it, change it from the same connection,
/// take the push, then delete it. Every step is asserted, and the program prints
/// what actually happened rather than a bare boolean.
///
/// ```
/// startup.cmd -m standalone          # in the Nacos distribution
/// timeout 60 moon run cmd/example
/// ```
///
/// ## Why every step polls instead of reading once
///
/// A publish returns `200` **before** the new value is readable. Nacos persists
/// asynchronously: the request handler writes through the store and then queues a
/// dump that refreshes the memory cache and the on-disk snapshot, and a read is
/// answered from that cache. On a live 2.4.3 server the gap is tens of
/// milliseconds — `config-trace.log` shows `persist|pub`, then `pull|not-found`,
/// then `dump|ok`, then `pull|ok` for the same key.
///
/// This is not a client-side caching artefact: the official clients read the same
/// cache and see the same window. A caller that publishes and immediately reads
/// is racing the server, so this example waits for the value it expects. Retrying
/// on *read* is correct; retrying the *write* would risk a double apply.
///
/// ## Two details, both learned the hard way on the M1 smoke binary
///
/// - Everything goes to **stderr**. stdout is block-buffered and this process
///   does not exit on its own (see below), so `println` output would never flush.
/// - The process must be run under `timeout`. `NacosClient::close` detaches the
///   socket but does not wake the reader parked on it, so `with_task_group` waits
///   for the server to hang up.
async fn main {
  let server = "127.0.0.1:8848"
  let key = @moon-nacos-client.ConfigKey::new("m2-example.yaml")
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
    run_round_trip(config, key)
    client.close()
    eprintln("close   : ok, is_closed=" + client.is_closed().to_string())
  })
}

///|
/// How long to wait for the server's dump to catch up. Generous on purpose: a
/// slow machine under a loaded suite can take a few hundred milliseconds, and the
/// only cost of a long deadline is that a genuine failure reports later.
let settle_timeout_ms : Int32 = 5000

///|
/// A digest no config can have. Sending it as a CAS precondition is the only way
/// to observe the guard working — a *matching* digest succeeds silently, so
/// nothing distinguishes "checked and passed" from "not checked at all".
let all_zeros_md5 : String = "00000000000000000000000000000000"

///|
async fn run_round_trip(
  config : @moon-nacos-client.ConfigClient,
  key : @moon-nacos-client.ConfigKey,
) -> Unit {
  let first = "replicas: 1\n"
  let second = "replicas: 3\n"

  // Start from a clean slate so a leftover config from a previous run cannot
  // make the assertions below pass for the wrong reason.
  let _ = config.remove_config(key) catch { _ => false }
  if !await_config(config, key, None) {
    eprintln("vacuum  : FAILED — the key would not go away")
    return
  }
  eprintln("vacuum  : ok, the key is absent")

  match config.publish_config(key, first) {
    true => eprintln("publish : accepted")
    false => eprintln("publish : REJECTED")
  }
  if !await_config(config, key, Some(first)) {
    eprintln(
      "read    : FAILED — the value we published never became readable",
    )
    return
  }
  match config.get_config(key) {
    Some(value) => eprintln("read    : content matches, md5=" + value.md5)
    None => eprintln("read    : vanished between the poll and the read")
  }

  let changed = config.subscribe(key) catch {
    err => {
      eprintln("listen  : FAILED — " + err.to_string())
      return
    }
  }
  eprintln(
    "listen  : " +
    changed.length().to_string() +
    " key(s) reported stale on subscribe (expect 0: the md5 already matches)",
  )

  let _ = config.publish_config(key, second) catch {
    err => {
      eprintln("update  : FAILED — " + err.to_string())
      return
    }
  }
  eprintln("update  : published a new value")

  let notified = config.next_change(10000) catch {
    err => {
      eprintln("notify  : FAILED — " + err.to_string())
      return
    }
  }
  match notified {
    Some(changed_key) =>
      eprintln("notify  : push received for " + changed_key.to_string())
    None => eprintln("notify  : MISSING — no push within 10s")
  }

  // The push carried no content, so this second read is not redundant: it is the
  // only way to learn the new value. Hence the poll again — the push races the
  // server's own dump just as a write does.
  if await_config(config, key, Some(second)) {
    eprintln("reread  : content is the new value")
  } else {
    eprintln("reread  : FAILED — still not the new value")
  }

  // Compare-and-set, both arms. A stale digest must be **refused** — otherwise
  // two writers silently clobber each other — and a matching one must be
  // **accepted**, or the guard would be useless in the other direction.
  //
  // There is no create-if-absent arm to check: Nacos compares the digest only
  // when it is non-blank, so "must not exist" cannot be expressed at all.
  let refused : Result[Bool, @moon-nacos-client.NacosError] = Ok(
    config.publish_config_cas(key, "stale-write\n", all_zeros_md5),
  ) catch {
    err => Err(err)
  }
  match refused {
    Ok(_) =>
      eprintln("cas     : ACCEPTED a stale digest — the guard is not working")
    Err(err) =>
      eprintln(
        "cas     : refused a stale digest as expected (" + err.to_string() + ")",
      )
  }

  // Re-read rather than reusing the md5 from before the subscribe: the failed
  // write above should not have changed anything, but the digest to match is
  // whatever the server holds now.
  let current_md5 = match config.get_config(key) {
    Some(value) => value.md5
    None => ""
  }
  let accepted : Result[Bool, @moon-nacos-client.NacosError] = Ok(
    config.publish_config_cas(key, "cas-applied\n", current_md5),
  ) catch {
    err => Err(err)
  }
  match accepted {
    Ok(_) => eprintln("cas     : accepted the matching digest")
    Err(err) =>
      eprintln("cas     : REFUSED a matching digest (" + err.to_string() + ")")
  }

  let _ = config.unsubscribe(key) catch { _ => false }
  let _ = config.remove_config(key) catch { _ => false }
  if await_config(config, key, None) {
    eprintln("remove  : ok, the key is gone")
  } else {
    eprintln("remove  : FAILED — the key survived")
  }
  eprintln("RESULT  : all M2 checks reported above")
}

///|
/// Poll until the config reads as `expected`, or give up after
/// `settle_timeout_ms`. `None` means "expect it to be absent".
async fn await_config(
  config : @moon-nacos-client.ConfigClient,
  key : @moon-nacos-client.ConfigKey,
  expected : String?,
) -> Bool {
  let mut remaining = settle_timeout_ms
  while remaining > 0 {
    let actual = config.get_config(key) catch { _ => None }
    let matches = match (expected, actual) {
      (None, None) => true
      (Some(want), Some(value)) => value.content == want
      _ => false
    }
    if matches {
      return true
    }
    @async.sleep(100)
    remaining = remaining - 100
  }
  false
}
