// Whitebox tests for the on-disk snapshot format.
//
// The filesystem round trip is intentionally not unit-tested here: this
// project's native build has no C stub linked for `moonbitlang/async/fs`,
// so any fs call panics in the test executable. The format itself — escaping,
// key/value parsing, hostile filenames — is pure and is covered below.

///|
test "json_string escapes the characters that would break the file" {
  assert_eq(json_string("plain"), "\"plain\"")
  assert_eq(json_string("a\"b\\c"), "\"a\\\"b\\\\c\"")
  assert_eq(json_string("line\nbreak\ttab"), "\"line\\nbreak\\ttab\"")
  assert_eq(json_string("\u{01}"), "\"\\u0001\"")
  // Non-ASCII content is written verbatim; UTF-8 is valid JSON.
  assert_eq(json_string("你好"), "\"你好\"")
}

///|
test "entry_json round-trips a complete config entry" {
  let key = @types.ConfigKey::new("greeter/config.json")
    .with_group("MY_GROUP")
    .with_tenant("prod")
  let value : @types.ConfigValue = {
    content: "{ \"hi\": \"你好\" }\n",
    md5: "abc123",
    content_type: "json",
  }
  let text = entry_json(key, value)
  let parsed = @json.parse(text)
  match (key_of_json(parsed), value_of_json(parsed)) {
    (Some(k), Some(v)) => {
      assert_eq(k.data_id, key.data_id)
      assert_eq(k.group, key.group)
      assert_eq(k.tenant, key.tenant)
      assert_eq(v.content, value.content)
      assert_eq(v.md5, value.md5)
      assert_eq(v.content_type, value.content_type)
    }
    _ => fail("entry_json did not round-trip: " + text)
  }
}

///|
test "a snapshot body without content_type still loads" {
  let parsed = @json.parse(
    "{\"data_id\":\"a\",\"group\":\"g\",\"tenant\":\"\",\"content\":\"x\",\"md5\":\"m\"}",
  )
  match value_of_json(parsed) {
    Some(v) => {
      assert_eq(v.content, "x")
      assert_eq(v.content_type, "")
    }
    None => fail("legacy body rejected")
  }
}

///|
test "malformed bodies are rejected instead of yielding half a key" {
  assert_true(key_of_json(@json.parse("[]")) is None)
  assert_true(key_of_json(@json.parse("{\"data_id\":\"a\"}")) is None)
  assert_true(value_of_json(@json.parse("{\"content\":\"x\"}")) is None)
  // Stale-file pruning only deletes bodies that are complete snapshot entries;
  // another JSON file sharing the directory must be left alone.
  let valid = entry_json(@types.ConfigKey::new("a"), {
    content: "x",
    md5: "m",
    content_type: "text",
  })
  assert_true(looks_like_snapshot(valid))
  assert_false(looks_like_snapshot("{\"other\":1}"))
  assert_false(looks_like_snapshot("not json"))
}

///|
test "filenames cannot contain separators or parent traversal" {
  assert_eq(sanitize_filename_part("app.yaml"), "app_yaml")
  assert_eq(
    sanitize_filename_part("greeter/config.json"),
    "greeter_config_json",
  )
  assert_eq(sanitize_filename_part("a:b<c>d?e"), "a_b_c_d_e")
  let name = snapshot_filename(@types.ConfigKey::new("../evil"))
  assert_false(name.contains("/"))
  assert_false(name.contains("\\"))
  assert_false(name.contains(".."))
  // The real key survives in the body even though the filename is sanitized.
  let parsed = @json.parse(
    entry_json(@types.ConfigKey::new("../evil"), {
      content: "x",
      md5: "d",
      content_type: "text",
    }),
  )
  match key_of_json(parsed) {
    Some(k) => assert_eq(k.data_id, "../evil")
    None => fail("sanitized key lost from body")
  }
}
