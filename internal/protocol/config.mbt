// The config-centre half of the protocol: request bodies going out, response
// bodies coming back.
//
// Field names are read off the Java classes under
// `alibaba/nacos/api/src/main/java/com/alibaba/nacos/api/config/remote/`:
//
//   AbstractConfigRequest  { dataId, group, tenant }        (all config calls)
//   ConfigQueryRequest     + { tag, localMd5 }
//   ConfigPublishRequest   + { content, casMd5, additionMap }
//   ConfigRemoveRequest    + { tag }
//   ConfigBatchListenRequest { listen, configListenContexts: [{group, md5, dataId, tenant}] }
//   ConfigChangeNotifyRequest { dataId, group, tenant, module }   (server push)
//
// An absent `tenant` and `tenant: ""` mean the same thing to Nacos (the public
// namespace), so we omit the field when it is empty — that keeps our bodies
// identical to what the Java client sends for a default-namespace call.

///|
/// `ConfigQueryResponse.CONFIG_NOT_FOUND`. This arrives as `resultCode` on an
/// otherwise well-formed reply: "the call worked, the config is not there". It
/// must not be turned into an error, or every read of an unwritten key would
/// look like a failure.
const CONFIG_NOT_FOUND : Int32 = 300

///|
/// `ConfigQueryResponse.CONFIG_NOT_MODIFIED` (3.3+): the `localMd5` the caller
/// sent already matches the server's, so the reply deliberately carries no
/// content. Only reachable when a caller passes `localMd5`; our `get_config`
/// never does, and `parse_config_query_response` reports it as "absent" rather
/// than inventing a third state.
const CONFIG_NOT_MODIFIED : Int32 = 304

///|
/// Whether a reply is really "that config does not exist".
///
/// Verified against a live 2.4.3 server: the answer arrives on the **failure**
/// path — `resultCode` 500 carrying `errorCode` 300 — not as a 300 `resultCode`.
/// `ConfigQueryResponse.CONFIG_NOT_FOUND` is the *error* code, and the constant
/// worth checking is `errorCode`. A server may also use the 300 as a plain
/// `resultCode`, so both spellings are accepted rather than betting on one.
pub fn ResponseMeta::is_config_not_found(self : ResponseMeta) -> Bool {
  self.error_code == CONFIG_NOT_FOUND || self.result_code == CONFIG_NOT_FOUND
}

///|
/// The tail every Nacos request JSON carries: an empty header map (the auth
/// token travels in the *envelope* headers, not here) and the request id.
fn request_tail(request_id : String) -> String {
  "\"headers\":{},\"requestId\":\"" + json_escape(request_id) + "\""
}

///|
/// `"tenant":"…",` — or nothing at all when the caller is in the public
/// namespace.
fn tenant_field(tenant : String) -> String {
  if tenant == "" {
    ""
  } else {
    "\"tenant\":\"" + json_escape(tenant) + "\","
  }
}

///|
/// Body of a `ConfigQueryRequest`.
///
/// `local_md5` is the md5 of the copy the caller already holds. Leave it empty
/// to always get the content back; set it and a server on 3.3+ may answer
/// `304` with no body.
pub fn config_query_body(
  request_id : String,
  key : @types.ConfigKey,
  tag : String,
  local_md5 : String,
) -> String {
  let mut out = "{"
  out += "\"dataId\":\"" + json_escape(key.data_id) + "\","
  out += "\"group\":\"" + json_escape(key.group) + "\","
  out += tenant_field(key.tenant)
  if tag != "" {
    out += "\"tag\":\"" + json_escape(tag) + "\","
  }
  if local_md5 != "" {
    out += "\"localMd5\":\"" + json_escape(local_md5) + "\","
  }
  out += request_tail(request_id)
  out + "}"
}

///|
/// Body of a `ConfigPublishRequest`.
///
/// `cas_md5` is check-and-set: when **non-empty**, the server writes only if the
/// stored config's md5 equals it, and rejects the write otherwise. An empty
/// string is a plain, unguarded publish.
///
/// There is deliberately no "create only if absent" arm. Nacos has no such
/// primitive: `ConfigPublishRequestHandler` (2.4.3) guards the comparison with
/// `StringUtils.isNotBlank(request.getCasMd5())`, so a blank digest skips the
/// check entirely rather than asserting absence. Exposing `Some("")` as
/// "create if missing" — which this client did until a live server proved
/// otherwise — silently overwrites whatever is already there.
pub fn config_publish_body(
  request_id : String,
  key : @types.ConfigKey,
  content : String,
  cas_md5 : String,
) -> String {
  let mut out = "{"
  out += "\"dataId\":\"" + json_escape(key.data_id) + "\","
  out += "\"group\":\"" + json_escape(key.group) + "\","
  out += tenant_field(key.tenant)
  out += "\"content\":\"" + json_escape(content) + "\","
  if cas_md5 != "" {
    out += "\"casMd5\":\"" + json_escape(cas_md5) + "\","
  }
  out += request_tail(request_id)
  out + "}"
}

///|
/// Body of a `ConfigRemoveRequest`. Removing a config that is not there is a
/// success on the server side, so callers get no `NotFound` from this.
pub fn config_remove_body(
  request_id : String,
  key : @types.ConfigKey,
  tag : String,
) -> String {
  let mut out = "{"
  out += "\"dataId\":\"" + json_escape(key.data_id) + "\","
  out += "\"group\":\"" + json_escape(key.group) + "\","
  out += tenant_field(key.tenant)
  if tag != "" {
    out += "\"tag\":\"" + json_escape(tag) + "\","
  }
  out += request_tail(request_id)
  out + "}"
}

///|
/// One entry of a batch listen: which config, and the md5 the client currently
/// believes in.
pub(all) struct ConfigListenItem {
  key : @types.ConfigKey
  /// The md5 the caller last saw. `""` means "I hold nothing", which makes the
  /// server report the config as changed — that is how a fresh subscribe gets
  /// its initial callback.
  md5 : String
}

///|
/// Body of a `ConfigBatchListenRequest`.
///
/// `listen = true` is **additive**: each call adds the listed contexts to the
/// server-side listen set for this connection; it does not replace the set. The
/// caller is responsible for not re-registering a key it already holds an
/// interest in.
///
/// `listen = false` drops the listed contexts again, which is what
/// `unsubscribe` sends.
pub fn config_batch_listen_body(
  request_id : String,
  listen : Bool,
  items : Array[ConfigListenItem],
) -> String {
  let mut out = "{"
  out += "\"listen\":" + (if listen { "true" } else { "false" }) + ","
  out += "\"configListenContexts\":["
  let mut first = true
  for item in items {
    if !first {
      out += ","
    }
    first = false
    out += "{"
    out += "\"dataId\":\"" + json_escape(item.key.data_id) + "\","
    out += "\"group\":\"" + json_escape(item.key.group) + "\","
    out += tenant_field(item.key.tenant)
    out += "\"md5\":\"" + json_escape(item.md5) + "\"}"
  }
  out += "],"
  out += request_tail(request_id)
  out + "}"
}

///|
/// Read a `ConfigQueryResponse` into a value, or `None` when the server says
/// the config does not exist.
///
/// A `304` also lands in `None`: it means "you already have it", which for a
/// caller that did not pass `localMd5` can only be a server quirk, and treating
/// it as absent is safer than handing back an empty string as if it were the
/// content.
pub fn parse_config_query_response(
  meta : ResponseMeta,
  body : String,
) -> @types.ConfigValue? raise @types.NacosError {
  if meta.is_config_not_found() || meta.result_code == CONFIG_NOT_MODIFIED {
    return None
  }
  match meta.to_error() {
    Some(err) => raise err
    None => ()
  }
  let json = parse_body(body)
  Some({
    content: json_field_string(json, "content"),
    md5: json_field_string(json, "md5"),
    content_type: json_field_string(json, "contentType"),
  })
}

///|
/// Read the `changedConfigs` of a `ConfigChangeBatchListenResponse`.
///
/// This is the answer to a *listen* call, not a push: the server compares each
/// context's md5 with its own and lists the ones that differ. An empty array is
/// the normal, healthy outcome — nothing changed since the client last looked.
pub fn parse_changed_configs(
  body : String,
) -> Array[@types.ConfigKey] raise @types.NacosError {
  let json = parse_body(body)
  let changed : Array[@types.ConfigKey] = []
  match json_field(json, "changedConfigs") {
    Some(Array(items)) =>
      for item in items {
        let key = config_key_of(item)
        if key.data_id != "" {
          changed.push(key)
        }
      }
    _ => ()
  }
  changed
}

///|
/// Read a `ConfigChangeNotifyRequest` — the push the server sends when a config
/// the connection listens to changes.
///
/// The push carries only the key, never the new content: the client is expected
/// to fetch it. That is deliberate on Nacos' side (a push may fan out to
/// thousands of connections), and it means a subscriber callback must re-read.
pub fn parse_config_change_notify(
  body : String,
) -> @types.ConfigKey? raise @types.NacosError {
  let json = parse_body(body)
  let key = config_key_of(json)
  if key.data_id == "" {
    None
  } else {
    Some(key)
  }
}

///|
/// Pull a config key out of any JSON object shaped like the listen/notify
/// payloads. Both use the same three field names, so one reader serves them.
fn config_key_of(json : Json) -> @types.ConfigKey {
  {
    data_id: json_field_string(json, "dataId"),
    group: json_field_string(json, "group"),
    tenant: json_field_string(json, "tenant"),
  }
}

///|
/// Whether a pushed payload is a config change notification. `metadata.type`
/// is the server's class name, so this is the whole routing decision.
pub fn is_config_change_notify(type_name : String) -> Bool {
  type_name == "ConfigChangeNotifyRequest"
}
