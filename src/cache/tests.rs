//! `cache`'s unit tests: what is cacheable, the names, the keys and the
//! configuration parse. The Valkey-backed behaviour is in `tests/cache.rs` and
//! `tests/cache_invalidation.rs`.

use std::collections::HashMap;

use super::*;

fn resolved(id: &str) -> db::ResolvedTag {
    db::ResolvedTag {
        submitted: "decision".into(),
        canonical: "decision".into(),
        id: id.into(),
        ..Default::default()
    }
}

fn expansion(canonical_id: &str, ids: &[&str]) -> db::TagExpansion {
    db::TagExpansion {
        name: "decision".into(),
        canonical_id: canonical_id.into(),
        ids: Some(db::TagIdSet {
            ids: ids.iter().map(|s| s.to_string()).collect(),
        }),
    }
}

#[test]
fn the_names_are_valid() {
    let (ns, epoch) = names(NAMESPACE);
    assert_eq!(ns.as_str(), "tag");
    assert_eq!(epoch.as_str(), "vocab");
    for rpc in [Rpc::ResolveTags, Rpc::BatchGetTags, Rpc::ExpandTags] {
        assert!(Kind::new(rpc.kind()).is_ok(), "{rpc:?}");
    }
}

#[test]
fn a_resolve_with_every_id_is_cacheable_and_an_empty_id_is_not() {
    let known = db::ResolveTagsResponse {
        tags: vec![resolved("yadgar:tag:1"), resolved("yadgar:tag:2")],
    };
    assert!(resolve_cacheable(&known));
    let prefix = db::ResolveTagsResponse {
        tags: vec![resolved("yadgar:tag:1"), resolved("")],
    };
    assert!(!resolve_cacheable(&prefix));
    assert!(!resolve_cacheable(&db::ResolveTagsResponse::default()));
}

#[test]
fn a_batch_with_an_unknown_id_is_not_cacheable() {
    let tag = db::Tag {
        name: "decision".into(),
        ..Default::default()
    };
    let known = db::BatchGetTagsResponse {
        tags: vec![tag.clone()],
        unknown_ids: vec![],
    };
    assert!(batch_cacheable(&known));
    let unknown = db::BatchGetTagsResponse {
        tags: vec![tag],
        unknown_ids: vec!["yadgar:tag:nope".into()],
    };
    assert!(!batch_cacheable(&unknown));
}

#[test]
fn an_empty_expansion_is_not_cacheable() {
    let known = db::ExpandTagsResponse {
        expansions: vec![expansion("yadgar:tag:1", &["yadgar:tag:1"])],
    };
    assert!(expand_cacheable(&known));
    let unknown = db::ExpandTagsResponse {
        expansions: vec![
            expansion("yadgar:tag:1", &["yadgar:tag:1"]),
            expansion("", &[]),
        ],
    };
    assert!(!expand_cacheable(&unknown));
    assert!(!expand_cacheable(&db::ExpandTagsResponse::default()));
}

#[test]
fn keys_differ_by_rpc_order_and_part_boundaries() {
    let cache = ReadCache::disabled();
    let ab = vec!["a".to_string(), "b".to_string()];
    let ba = vec!["b".to_string(), "a".to_string()];
    let joined = vec!["ab".to_string()];
    let k = cache.key(Rpc::ExpandTags, &ab);
    assert_eq!(k, cache.key(Rpc::ExpandTags, &ab), "a key is deterministic");
    assert_ne!(
        k,
        cache.key(Rpc::BatchGetTags, &ab),
        "the RPC is in the key"
    );
    assert_ne!(
        k,
        cache.key(Rpc::ExpandTags, &ba),
        "the order is in the key"
    );
    assert_ne!(
        k,
        cache.key(Rpc::ExpandTags, &joined),
        "parts keep their bounds"
    );
    assert!(k.as_str().starts_with("yc1:tag:expand_tags:"));
}

fn lookup(vars: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
    let map: HashMap<String, String> = vars
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    move |name| map.get(name).cloned()
}

const DISABLED: [(&str, &str); 4] = [
    ("TAG_CACHE_ENABLED", "0"),
    ("TAG_CACHE_TTL_SECONDS", "300"),
    ("TAG_CACHE_MAX_ENTRY_BYTES", "16384"),
    ("TAG_CACHE_TIMEOUT_MS", "25"),
];

#[test]
fn a_disabled_cache_reads_no_valkey_variable() {
    let config = Config::from_lookup(&lookup(&DISABLED)).expect("a disabled cache parses");
    assert!(!config.enabled());
    assert!(config.watched_files().is_empty());
}

#[test]
fn every_tag_cache_setting_is_required_also_when_disabled() {
    for missing in DISABLED.map(|(k, _)| k) {
        let vars: Vec<_> = DISABLED
            .into_iter()
            .filter(|(k, _)| *k != missing)
            .collect();
        let err = Config::from_lookup(&lookup(&vars)).expect_err(missing);
        assert_eq!(err.variable(), missing);
    }
}

#[test]
fn an_enabled_cache_requires_the_valkey_hop() {
    let mut vars = DISABLED.to_vec();
    vars[0] = ("TAG_CACHE_ENABLED", "1");
    let err = Config::from_lookup(&lookup(&vars)).expect_err("no hop");
    assert_eq!(err.variable(), "YADGAR_VALKEY_ADDR");
    vars.push(("YADGAR_VALKEY_ADDR", "valkey:6379"));
    vars.push(("VALKEY_TLS_ENABLED", "0"));
    let config = Config::from_lookup(&lookup(&vars)).expect("a cleartext hop parses");
    assert!(config.enabled());
}
