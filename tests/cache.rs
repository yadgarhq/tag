//! S10: what the read cache serves, and what it never serves.
//!
//! Against a REAL Valkey (`YADGAR_TEST_VALKEY`; unset is a failure, never a
//! skip). Each case has its own namespace and ids, so cases that run in
//! parallel or rerun against the same server cannot see each other.

mod support;

use std::time::Duration;

use support::read_cache::{connected, namespace, unreachable, Vocab};
use tonic::Request;
use yadgar_tag::cache::{Config, ReadCache};
use yadgar_tag::pb::yadgar::common::v1 as common;
use yadgar_tag::pb::yadgar::tagapi::v1 as api;
use yadgar_tag::pb::yadgar::tagapi::v1::tag_service_server::TagService;

/// Longer than the write bound (`TAG_CACHE_TIMEOUT_MS` 250 in the rig): the
/// spawned write has landed or failed by then. The caller's answer never
/// waits on it, so a test must.
const SETTLE: Duration = Duration::from_millis(600);

fn batch(ids: &[String]) -> Request<api::BatchGetTagsRequest> {
    Request::new(api::BatchGetTagsRequest {
        scope: None,
        ids: ids.to_vec(),
    })
}

fn expand(names: &[String]) -> Request<api::ExpandTagsRequest> {
    Request::new(api::ExpandTagsRequest {
        scope: None,
        tags: names.to_vec(),
    })
}

fn resolve(names: &[String], reject_unknown: bool, key: &str) -> Request<api::ResolveTagsRequest> {
    Request::new(api::ResolveTagsRequest {
        idempotency: Some(common::Idempotency {
            key: key.to_owned(),
        }),
        scope: None,
        tags: names.to_vec(),
        reject_unknown,
    })
}

#[tokio::test]
async fn a_cached_batch_get_is_served_without_reaching_tag_db() {
    let vocab = Vocab::new();
    let (tag, _) = vocab.tag(connected(&namespace(), 300).await).await;
    let ids = vec![vocab.id(&vocab.name("decision"))];

    let first = tag.batch_get_tags(batch(&ids)).await.expect("first");
    tokio::time::sleep(SETTLE).await;
    let second = tag.batch_get_tags(batch(&ids)).await.expect("second");

    assert_eq!(vocab.calls().batch, 1, "the second read must be a hit");
    assert_eq!(first.into_inner(), second.into_inner());
}

#[tokio::test]
async fn a_cached_expand_is_served_without_reaching_tag_db() {
    let vocab = Vocab::new();
    let (tag, _) = vocab.tag(connected(&namespace(), 300).await).await;
    let names = vec![vocab.name("decision")];

    let first = tag.expand_tags(expand(&names)).await.expect("first");
    tokio::time::sleep(SETTLE).await;
    let second = tag.expand_tags(expand(&names)).await.expect("second");

    assert_eq!(vocab.calls().expand, 1, "the second read must be a hit");
    assert_eq!(first.into_inner(), second.into_inner());
}

#[tokio::test]
async fn a_cached_read_only_resolve_is_served_and_keeps_each_callers_spelling() {
    let vocab = Vocab::new();
    let (tag, _) = vocab.tag(connected(&namespace(), 300).await).await;
    let name = vocab.name("decision");

    let first = tag
        .resolve_tags(resolve(std::slice::from_ref(&name), true, ""))
        .await
        .expect("first")
        .into_inner();
    tokio::time::sleep(SETTLE).await;
    let second = tag
        .resolve_tags(resolve(std::slice::from_ref(&name), true, ""))
        .await
        .expect("second")
        .into_inner();
    assert_eq!(vocab.calls().resolve, 1, "the second read must be a hit");
    assert_eq!(first, second);

    // The entry is tag-db's answer under the normalised name, so another
    // spelling of the same name is a hit that answers ITS spelling.
    let shouted = name.to_uppercase();
    let third = tag
        .resolve_tags(resolve(std::slice::from_ref(&shouted), true, ""))
        .await
        .expect("third")
        .into_inner();
    assert_eq!(vocab.calls().resolve, 1, "another spelling is the same key");
    assert_eq!(third.tags[0].submitted, shouted);
    assert_eq!(third.tags[0].id, first.tags[0].id);
}

#[tokio::test]
async fn a_writing_resolve_always_reaches_tag_db() {
    let vocab = Vocab::new();
    let (tag, _) = vocab.tag(connected(&namespace(), 300).await).await;
    let names = vec![vocab.name("decision")];

    tag.resolve_tags(resolve(&names, false, "memory:k1"))
        .await
        .expect("k1");
    tokio::time::sleep(SETTLE).await;
    tag.resolve_tags(resolve(&names, false, "memory:k2"))
        .await
        .expect("k2");

    assert_eq!(vocab.calls().resolve, 2, "a writing call is never cached");
}

#[tokio::test]
async fn an_answer_with_an_unknown_name_or_id_or_an_empty_id_is_not_cached() {
    let vocab = Vocab::new();
    let (tag, _) = vocab.tag(connected(&namespace(), 300).await).await;
    let nope = vec![vocab.name("nope")];
    let unknown = vec![
        vocab.id(&vocab.name("decision")),
        vocab.id(&vocab.name("nope")),
    ];
    let prefix = vec![vocab.name("prefix")];

    for _ in 0..2 {
        let expanded = tag.expand_tags(expand(&nope)).await.expect("expand");
        assert!(expanded.into_inner().expansions[0].canonical_id.is_empty());
        let got = tag.batch_get_tags(batch(&unknown)).await.expect("batch");
        assert_eq!(got.into_inner().unknown_ids.len(), 1);
        let resolved = tag
            .resolve_tags(resolve(&prefix, true, ""))
            .await
            .expect("resolve");
        assert!(resolved.into_inner().tags[0].id.is_empty());
        tokio::time::sleep(SETTLE).await;
    }

    let calls = vocab.calls();
    assert_eq!(calls.expand, 2, "an empty expansion is not cached");
    assert_eq!(calls.batch, 2, "an answer with an unknown id is not cached");
    assert_eq!(calls.resolve, 2, "an answer with an empty id is not cached");
}

#[tokio::test]
async fn list_tags_is_never_cached() {
    let vocab = Vocab::new();
    let (tag, _) = vocab.tag(connected(&namespace(), 300).await).await;
    let list = || {
        Request::new(api::ListTagsRequest {
            scope: None,
            status: Some(2), // PROPOSED: the curation queue.
            page_size: 0,
            page_token: String::new(),
        })
    };

    tag.list_tags(list()).await.expect("first");
    tokio::time::sleep(SETTLE).await;
    tag.list_tags(list()).await.expect("second");

    assert_eq!(vocab.calls().list, 2);
}

#[tokio::test]
async fn an_unreachable_cache_store_answers_from_tag_db_with_no_error() {
    let vocab = Vocab::new();
    let (tag, _) = vocab.tag(unreachable(&namespace()).await).await;
    let ids = vec![vocab.id(&vocab.name("decision"))];

    for _ in 0..2 {
        let got = tag
            .batch_get_tags(batch(&ids))
            .await
            .expect("the cache fails open");
        assert_eq!(got.into_inner().tags.len(), 1);
    }

    assert_eq!(vocab.calls().batch, 2, "every read reached tag-db");
}

/// Criterion 9 through the boot path: `TAG_CACHE_ENABLED=0` parsed by
/// `Config`, the cache built by `ReadCache::new` as `main` builds it, and no
/// Valkey variable set at all.
#[tokio::test]
async fn tag_cache_enabled_zero_through_config_sends_every_read_to_tag_db() {
    let vars = [
        ("TAG_CACHE_ENABLED", "0"),
        ("TAG_CACHE_TTL_SECONDS", "300"),
        ("TAG_CACHE_MAX_ENTRY_BYTES", "16384"),
        ("TAG_CACHE_TIMEOUT_MS", "25"),
    ];
    let config = Config::from_lookup(&|name| {
        vars.iter()
            .find(|(k, _)| *k == name)
            .map(|(_, v)| v.to_string())
    })
    .expect("a disabled cache needs no Valkey variable");
    assert!(!config.enabled());
    let vocab = Vocab::new();
    let (tag, _) = vocab.tag(ReadCache::new(config)).await;
    let ids = vec![vocab.id(&vocab.name("decision"))];
    let names = vec![vocab.name("decision")];

    for _ in 0..2 {
        tag.batch_get_tags(batch(&ids)).await.expect("batch");
        tag.expand_tags(expand(&names)).await.expect("expand");
        tag.resolve_tags(resolve(&names, true, ""))
            .await
            .expect("resolve");
        tokio::time::sleep(SETTLE).await;
    }

    let calls = vocab.calls();
    assert_eq!((calls.batch, calls.expand, calls.resolve), (2, 2, 2));
}

#[tokio::test]
async fn a_disabled_cache_sends_every_read_to_tag_db() {
    let vocab = Vocab::new();
    let (tag, _) = vocab.tag(ReadCache::disabled()).await;
    let ids = vec![vocab.id(&vocab.name("decision"))];
    let names = vec![vocab.name("decision")];

    for _ in 0..2 {
        tag.batch_get_tags(batch(&ids)).await.expect("batch");
        tag.expand_tags(expand(&names)).await.expect("expand");
        tag.resolve_tags(resolve(&names, true, ""))
            .await
            .expect("resolve");
    }

    let calls = vocab.calls();
    assert_eq!((calls.batch, calls.expand, calls.resolve), (2, 2, 2));
}
