// Disk persistence for the in-memory snapshot.
//
// The memory snapshot already answers `get_config` during an outage; it lives
// and dies with the process. Persisting it extends the same guarantee across a
// restart: a client that has read a config once comes back up still knowing the
// last value the server confirmed — even if the server is down at boot.
//
// Two deliberate properties:
//
// - **One JSON file per config**, named by a sanitized `group@@dataId@@tenant`.
//   The body also stores the key itself, because the sanitization is not
//   reversible and the snapshot must restore exact keys.
// - **Nothing here invents a value.** `load` only repopulates what a previous
//   process was actually told by the server, and a write still drops the entry
//   (see `snapshot.mbt`) — the on-disk copy inherits the same rule through the
//   same `put`/`remove` path.
//
// The JSON body is built by hand (`json_string`) rather than through the core
// JSON writer: the file format is fixed and tiny, and hand-building keeps the
// write path free of deprecation noise. Parsing stays on `@json.parse`.
//
// Filesystem errors surface as `NacosError::Snapshot`: they are local faults
// (bad path, no permission), not network weather, so they are not retryable.

///|
/// Replace characters a file name cannot carry (Windows in particular) with `_`.
///
/// Normal dataIds — `application.yaml`, `greeter/config.json` — only ever hit
/// the `/`, which becomes `_`. The mapping is not reversible; that is why the
/// file body stores the real key.
fn sanitize_filename_part(part : String) -> String {
  let out = StringBuilder()
  for ch in part {
    let code = ch.to_int()
    // Windows-forbidden: < > : " / \ | ? *  — and anything below space.
    // Dots are replaced too: `..` in a dataId must never produce a path that
    // looks like a parent traversal, even after the slashes are gone.
    let forbidden = code == 46 ||
      code == 60 ||
      code == 62 ||
      code == 58 ||
      code == 34 ||
      code == 47 ||
      code == 92 ||
      code == 124 ||
      code == 63 ||
      code == 42
    if forbidden || code < 32 {
      out.write_char('_')
    } else {
      out.write_char(ch)
    }
  }
  out.to_string()
}

///|
fn snapshot_filename(key : @types.ConfigKey) -> String {
  sanitize_filename_part(key.group) +
  "@@" +
  sanitize_filename_part(key.data_id) +
  "@@" +
  sanitize_filename_part(key.tenant) +
  ".json"
}

///|
fn hex_digit(nibble : Int32) -> Char {
  let code = if nibble < 10 { 48 + nibble } else { 87 + nibble } // '0'.. '9' / 'a'.. 'f'
  code.unsafe_to_char()
}

///|
/// A JSON string literal with the mandatory escapes (`"`, `\`, and the C0
/// controls, which is what config bodies realistically carry).
fn json_string(s : String) -> String {
  let out = StringBuilder()
  out.write_char('"')
  for ch in s {
    match ch.to_int() {
      34 => out.write_string("\\\"")
      92 => out.write_string("\\\\")
      10 => out.write_string("\\n")
      13 => out.write_string("\\r")
      9 => out.write_string("\\t")
      code if code < 32 => {
        out.write_string("\\u")
        out.write_char(hex_digit((code >> 12) & 0xF))
        out.write_char(hex_digit((code >> 8) & 0xF))
        out.write_char(hex_digit((code >> 4) & 0xF))
        out.write_char(hex_digit(code & 0xF))
      }
      _ => out.write_char(ch)
    }
  }
  out.write_char('"')
  out.to_string()
}

///|
fn entry_json(key : @types.ConfigKey, value : @types.ConfigValue) -> String {
  "{ \"data_id\": " +
  json_string(key.data_id) +
  ", \"group\": " +
  json_string(key.group) +
  ", \"tenant\": " +
  json_string(key.tenant) +
  ", \"content\": " +
  json_string(value.content) +
  ", \"md5\": " +
  json_string(value.md5) +
  ", \"content_type\": " +
  json_string(value.content_type) +
  " }"
}

///|
fn key_of_json(json : Json) -> @types.ConfigKey? {
  guard json is Object(map) else { return None }
  let data_id = match map.get("data_id") {
    Some(String(s)) => s
    _ => return None
  }
  let group = match map.get("group") {
    Some(String(s)) => s
    _ => return None
  }
  let tenant = match map.get("tenant") {
    Some(String(s)) => s
    _ => return None
  }
  Some(@types.ConfigKey::new(data_id).with_group(group).with_tenant(tenant))
}

///|
fn value_of_json(json : Json) -> @types.ConfigValue? {
  guard json is Object(map) else { return None }
  let content = match map.get("content") {
    Some(String(s)) => s
    _ => return None
  }
  let md5 = match map.get("md5") {
    Some(String(s)) => s
    _ => return None
  }
  let content_type = match map.get("content_type") {
    Some(String(s)) => s
    _ => ""
  }
  Some({ content, md5, content_type, })
}

///|
/// Whether a file body is a complete snapshot entry written by this module.
/// Used when pruning stale files so unrelated JSON in the directory is never
/// deleted.
fn looks_like_snapshot(text : String) -> Bool {
  let json = @json.parse(text) catch { _ => return false }
  key_of_json(json) is Some(_) && value_of_json(json) is Some(_)
}

///|
/// Write every remembered config to `dir`, one JSON file per entry.
///
/// The directory is created if needed; existing files are overwritten. Returns
/// the number of files written. Call this after a successful read — the moment
/// you know the value is real — rather than on a timer.
///
/// Snapshot files left behind by entries that are no longer in memory (a config
/// deleted on the server, or a snapshot invalidated by a local write) are
/// removed, so a later `load` cannot resurrect a deleted value. Only files that
/// parse as complete snapshot entries are considered for deletion.
pub async fn ConfigSnapshot::save(
  self : ConfigSnapshot,
  dir : String,
) -> Int32 raise @types.NacosError {
  @fs.mkdir(dir, recursive=true, allow_exist=true) catch {
    err =>
      raise @types.NacosError::Snapshot("mkdir " + dir + ": " + err.to_string())
  }
  let mut written = 0
  let written_names : Array[String] = []
  for entry in self.entries {
    let name = snapshot_filename(entry.key)
    let path = dir + "/" + name
    // A write that fails mid-way must not leave a truncated body behind to be
    // loaded as truth later, so the file is closed before the error surfaces.
    let file = @fs.create(path) catch {
      err =>
        raise @types.NacosError::Snapshot(
          "create " + path + ": " + err.to_string(),
        )
    }
    let outcome : Result[Int32, @types.NacosError] = try {
      file.write(entry_json(entry.key, entry.value))
      file.sync()
      Ok(1)
    } catch {
      err =>
        Err(
          @types.NacosError::Snapshot("write " + path + ": " + err.to_string()),
        )
    }
    match outcome {
      Ok(_) => {
        file.close()
        written += 1
        written_names.push(name)
      }
      Err(err) => {
        file.close()
        raise err
      }
    }
  }
  let names = @fs.readdir(dir) catch {
    err =>
      raise @types.NacosError::Snapshot(
        "readdir " + dir + ": " + err.to_string(),
      )
  }
  for name in names {
    if name.has_suffix(".json") && !written_names.contains(name) {
      let path = dir + "/" + name
      let file = @fs.open(path, mode=ReadOnly) catch { _ => continue }
      let text = file.read_all() catch {
        _ => {
          file.close()
          continue
        }
      }
      file.close()
      let ours = looks_like_snapshot(text.text()) catch { _ => false }
      if ours {
        @fs.remove(path) catch {
          err =>
            raise @types.NacosError::Snapshot(
              "remove stale " + path + ": " + err.to_string(),
            )
        }
      }
    }
  }
  written
}

///|
/// Load every snapshot file in `dir` back into this snapshot.
///
/// Returns the number of entries restored. Files that are unreadable or not a
/// valid snapshot body are skipped rather than fatal — a torn file from a crash
/// should cost one stale value, not the whole snapshot. Loading only fills the
/// memory snapshot: the next successful read from the server overwrites it, and
/// during an outage `get_config` falls back to whatever was restored.
pub async fn ConfigSnapshot::load(
  self : ConfigSnapshot,
  dir : String,
) -> Int32 raise @types.NacosError {
  let names = @fs.readdir(dir) catch {
    err =>
      raise @types.NacosError::Snapshot(
        "readdir " + dir + ": " + err.to_string(),
      )
  }
  let mut restored = 0
  for name in names {
    let path = dir + "/" + name
    let file = @fs.open(path, mode=ReadOnly) catch { _ => continue }
    let bytes = file.read_all() catch {
      _ => {
        file.close()
        continue
      }
    }
    file.close()
    let json = @json.parse(bytes.text()) catch { _ => continue }
    let key = key_of_json(json)
    let value = value_of_json(json)
    match (key, value) {
      (Some(k), Some(v)) => {
        self.put(k, v)
        restored += 1
      }
      _ => continue
    }
  }
  restored
}
