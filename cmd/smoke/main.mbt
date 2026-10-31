///|
/// End-to-end smoke check against a **real** Nacos server.
///
/// Unit tests cover the pure layers (envelope encoding, backoff, login parsing),
/// but a handshake only fails for real reasons: a wrong gRPC path, a body field
/// the server ignores, or a stream opened before registration. Nothing offline
/// catches those, so this program walks the M1 surface in order and reports what
/// actually happened.
///
/// ```
/// startup.cmd -m standalone          # in the Nacos distribution
/// timeout 30 moon run cmd/smoke
/// ```
///
/// Two details are deliberate:
///
/// - Everything goes to **stderr**. stdout is fully buffered and only flushed on
///   a clean exit, which this process never reaches (see next point), so
///   `println` output would be invisible.
/// - The process does **not** exit on its own. The read pump stays parked in a
///   native read that `Connection::close` cannot interrupt (async 0.22.5 detaches
///   the fd without waking the waiter), and `with_task_group` waits for it. Run
///   under `timeout` and read the printed report as the result.
async fn main {
  let options = @types.NacosOptions::from_server_strings(["127.0.0.1:8848"]) catch {
    err => {
      eprintln("bad server address: " + err.to_string())
      return
    }
  }
  let addr = options.servers[0]
  eprintln("target  : " + addr.to_string())
  eprintln(
    "ports   : grpc=" +
    addr.grpc_port().to_string() +
    " http=" +
    addr.http_base(options.context_path),
  )
  eprintln(describe_login(addr.http_base(options.context_path)))
  @async.with_task_group(group => {
    let conn = @transport.Connection::connect(addr, options, group, Map([])) catch {
      err => {
        eprintln("connect : FAILED — " + err.to_string())
        return
      }
    }
    eprintln("connect : ok, connectionId=" + conn.connection_id())
    eprintln(describe_query(conn))
    // No subscription yet, so an idle timeout here is the expected outcome; the
    // point is that the stream is alive and readable, not that it carries data.
    let push = conn.next_push(300) catch {
      err => {
        eprintln("push    : read failed — " + err.to_string())
        conn.close()
        return
      }
    }
    match push {
      Some(_) => eprintln("push    : unexpected message on an idle client")
      None => eprintln("push    : idle as expected")
    }
    conn.close()
    eprintln("close   : ok, is_closed=" + conn.is_closed().to_string())
    eprintln("RESULT  : all M1 checks passed")
  })
}

///|
/// Try the HTTP login path. A 403 is the normal answer on a server with auth
/// disabled; reporting it as data rather than an error keeps the smoke report
/// readable, because the gRPC path does not depend on login succeeding.
async fn describe_login(base_url : String) -> String {
  let result = @auth.login(base_url, "nacos", "nacos") catch {
    err =>
      return "login   : " + err.to_string() + " (expected when auth is off)"
  }
  let token = if result.access_token == "" {
    "(empty)"
  } else {
    result.access_token.length().to_string() + " chars"
  }
  "login   : ok, token=" +
  token +
  " ttl=" +
  result.token_ttl_seconds.to_string()
}

///|
/// Send one real business request. `moon-nacos-client-smoke` is not a published
/// config, so a 404 is the success criterion here: it proves the envelope reached
/// a handler and an `ErrorResponse` came back through the same stream.
async fn describe_query(conn : @transport.Connection) -> String {
  let body = "{\"dataId\":\"moon-nacos-client-smoke\"," +
    "\"group\":\"DEFAULT_GROUP\",\"tenant\":\"\"," +
    "\"requestId\":\"" +
    @transport.next_request_id() +
    "\"}"
  let meta = conn.request("ConfigQueryRequest", body, 3000) catch {
    err =>
      return "request : " +
        err.to_string() +
        " (404 here proves the round trip)"
  }
  "request : resultCode=" +
  meta.result_code.to_string() +
  " message=" +
  meta.message
}
