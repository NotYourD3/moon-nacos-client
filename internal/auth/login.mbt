///|
/// What `/v1/auth/login` hands back on success.
///
/// `token_ttl_seconds` is the server-side lifetime; Nacos returns `18000` (5h)
/// by default, and `-1` when token expiry is disabled — callers treat a
/// non-positive TTL as "never refresh proactively".
pub(all) struct LoginResult {
  access_token : String
  token_ttl_seconds : Int64
  global_admin : Bool
}

///|
/// Form-encode the credentials.
///
/// Percent-encoding is mandatory here, not cosmetic: Nacos passwords routinely
/// contain `+`, `&` and `=`, all of which would otherwise be parsed as form
/// syntax and turn a valid password into a permanent 403.
pub fn login_form_body(username : String, password : String) -> String {
  "username=" +
  @percent.encode(username) +
  "&password=" +
  @percent.encode(password)
}

///|
pub fn login_path() -> String {
  "/v1/auth/login"
}

///|
fn login_json(body : String) -> Json raise @types.NacosError {
  let parsed = Some(@json.parse(body)) catch { _ => None }
  match parsed {
    Some(json) => json
    None => {
      let detail = "login response is not JSON: " + shorten(body, 120)
      raise @types.NacosError::Auth(detail)
    }
  }
}

///|
fn field(json : Json, key : String) -> Json? {
  if json is Object(fields) {
    fields.get(key)
  } else {
    None
  }
}

///|
/// Keep an error body short without slicing past the end of a small response.
fn shorten(text : String, limit : Int32) -> String {
  if text.length() <= limit {
    text
  } else {
    text[:limit].to_owned() + "…"
  }
}

///|
/// Parse the login response.
///
/// A missing or empty `accessToken` is an auth failure even though the HTTP
/// status was 200: Nacos answers `200` with an empty body when auth is disabled,
/// and callers must not proceed with an empty token.
pub fn parse_login_response(
  body : String,
) -> LoginResult raise @types.NacosError {
  let json = login_json(body)
  let token = match field(json, "accessToken") {
    Some(String(text)) => text
    _ => ""
  }
  if token == "" {
    raise @types.NacosError::Auth("login response carries no accessToken")
  }
  let ttl = match field(json, "tokenTtl") {
    Some(Number(value, ..)) => value.to_int64()
    _ => 0L
  }
  let admin = match field(json, "globalAdmin") {
    Some(True) => true
    _ => false
  }
  { access_token: token, token_ttl_seconds: ttl, global_admin: admin, }
}

///|
/// Log in against `POST {contextPath}/v1/auth/login`.
///
/// `base_url` is the HTTP base including the servlet context path, e.g.
/// `http://127.0.0.1:8848/nacos` — see `ServerAddr::http_base`.
pub async fn login(
  base_url : String,
  username : String,
  password : String,
  timeout_ms~ : Int32 = 5000,
) -> LoginResult raise @types.NacosError {
  let url = base_url + login_path()
  let headers : Map[@http.CaseInsensitiveString, String] = Map([
    (
      @http.CaseInsensitiveString("Content-Type"),
      "application/x-www-form-urlencoded",
    ),
  ])
  // The HTTP login is the one non-gRPC call the client makes, and it must not
  // be able to wedge a connect/reconnect forever on a server that accepts the
  // socket but never answers. The timeout covers connecting, headers and body.
  let outcome : Result[(Int32, String)?, String] = Ok(
    @async.with_timeout_opt(timeout_ms, () => {
      let (response, body) = @http.post(
        url,
        login_form_body(username, password),
        headers~,
      )
      let text = body.text() catch { _ => "" }
      (response.code, text)
    }),
  ) catch {
    err => Err(err.to_string())
  }
  match outcome {
    Err(message) => {
      let detail = "login request failed: " + message
      raise @types.NacosError::Transport(detail)
    }
    Ok(None) => {
      let detail = "login request timed out after " +
        timeout_ms.to_string() +
        "ms"
      raise @types.NacosError::Transport(detail)
    }
    Ok(Some((code, text))) => {
      // 403 is how Nacos says "wrong credentials" *and* how it says "auth is
      // off" on some builds; both are auth problems from the caller's point of
      // view, and the body distinguishes them.
      if code == 403 {
        let detail = "login rejected (403), wrong credentials or auth disabled on the server: " +
          shorten(text, 120)
        raise @types.NacosError::Auth(detail)
      }
      if code != 200 {
        let detail = "login failed with HTTP " +
          code.to_string() +
          ": " +
          shorten(text, 120)
        raise @types.NacosError::Auth(detail)
      }
      parse_login_response(text)
    }
  }
}
