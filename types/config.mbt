// Config-centre types: how a config item is named, and what a fetch returns.
//
// Nacos identifies a config by a three-part tuple — `dataId`, `group` and
// `tenant` — and by nothing else. Two configs with the same `dataId` in
// different groups are unrelated, and `tenant` (the namespace id) partitions the
// whole set. Keeping the tuple in one struct makes it impossible to pass a
// dataId where a group belongs.

///|
/// The group every config lands in when the caller does not say otherwise. It
/// is Nacos' own default, not our invention.
pub let default_group : String = "DEFAULT_GROUP"

///|
/// Names one config item.
pub(all) struct ConfigKey {
  data_id : String
  group : String
  /// Namespace id. `""` means the public namespace, which is also what an
  /// unset `namespace` in the connection setup means.
  tenant : String
}

///|
/// A key in `DEFAULT_GROUP` and the public namespace — the common case.
pub fn ConfigKey::new(data_id : String) -> ConfigKey {
  { data_id, group: default_group, tenant: "", }
}

///|
pub fn ConfigKey::with_group(self : ConfigKey, group : String) -> ConfigKey {
  { ..self, group, }
}

///|
pub fn ConfigKey::with_tenant(self : ConfigKey, tenant : String) -> ConfigKey {
  { ..self, tenant, }
}

///|
/// `group/dataId`, the way Nacos prints a key in its logs. Used for error
/// messages, never for identity — two keys can print the same here if a dataId
/// contains a slash.
pub fn ConfigKey::to_string(self : ConfigKey) -> String {
  self.group + "/" + self.data_id
}

///|
/// Whether two keys address the same config.
pub fn ConfigKey::equals(self : ConfigKey, other : ConfigKey) -> Bool {
  self.data_id == other.data_id &&
  self.group == other.group &&
  self.tenant == other.tenant
}

///|
/// What a successful fetch returned.
///
/// `md5` is the server's own digest of `content` (lowercase hex). We keep it
/// because the listen protocol is md5-based: a subscribe sends the md5 it last
/// saw, and the server only reports a change when the current md5 differs. It
/// is also the cheapest way to tell "same content" from "new content" without
/// comparing megabyte strings.
pub(all) struct ConfigValue {
  content : String
  md5 : String
  content_type : String
}

///|
pub fn ConfigValue::to_string(self : ConfigValue) -> String {
  "<config " + self.md5 + ", " + self.content.length().to_string() + " chars>"
}
