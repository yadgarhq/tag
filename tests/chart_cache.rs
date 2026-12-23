//! The chart's `cache.*` bounds are the bounds the pinned `yadgar-cache`
//! parses (S10). `chart/values.schema.json` states a `minimum` and a `maximum`
//! for each of `cache.ttlSeconds`, `cache.maxEntryBytes` and
//! `cache.timeoutMs`; this test hands each end, and one past each end, to the
//! library's own parse (`CacheSettings::from_lookup`). A pin move that widens
//! or narrows a range reds here, so the chart never admits a value the binary
//! refuses at boot, or refuses one it accepts.

use std::path::PathBuf;

use serde_json::Value;
use yadgar_cache::CacheSettings;

fn schema() -> Value {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("chart/values.schema.json");
    let text = std::fs::read_to_string(&path).expect("the schema must be readable");
    serde_json::from_str(&text).expect("the schema must be valid JSON")
}

/// The library's parse of one value for `variable`, the others valid.
fn parses(variable: &str, value: u64) -> bool {
    let vars = [
        ("TAG_CACHE_ENABLED", "1".to_owned()),
        ("TAG_CACHE_TTL_SECONDS", "300".to_owned()),
        ("TAG_CACHE_MAX_ENTRY_BYTES", "16384".to_owned()),
        ("TAG_CACHE_TIMEOUT_MS", "25".to_owned()),
    ];
    CacheSettings::from_lookup("TAG", &|name| {
        if name == variable {
            return Some(value.to_string());
        }
        vars.iter()
            .find(|(k, _)| *k == name)
            .map(|(_, v)| v.clone())
    })
    .is_ok()
}

#[test]
fn the_schema_bounds_are_the_library_bounds() {
    let schema = schema();
    for (key, variable) in [
        ("ttlSeconds", "TAG_CACHE_TTL_SECONDS"),
        ("maxEntryBytes", "TAG_CACHE_MAX_ENTRY_BYTES"),
        ("timeoutMs", "TAG_CACHE_TIMEOUT_MS"),
    ] {
        let leaf = &schema["properties"]["cache"]["properties"][key];
        assert_eq!(leaf["type"], "integer", "{key}");
        let minimum = leaf["minimum"].as_u64().expect("a minimum");
        let maximum = leaf["maximum"].as_u64().expect("a maximum");
        assert!(parses(variable, minimum), "{key}: the minimum must parse");
        assert!(parses(variable, maximum), "{key}: the maximum must parse");
        assert!(!parses(variable, minimum - 1), "{key}: below the minimum");
        assert!(!parses(variable, maximum + 1), "{key}: above the maximum");
    }
}

#[test]
fn the_switch_is_a_boolean() {
    assert_eq!(
        schema()["properties"]["cache"]["properties"]["enabled"]["type"],
        "boolean"
    );
}
