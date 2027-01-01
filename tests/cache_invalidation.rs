//! S10: a curation write that `tag-db` answers OK bumps the vocabulary
//! epoch, and the next read goes to `tag-db`, on every replica. A failed
//! bump still answers OK, is counted, and the TTL bounds the staleness.
//!
//! Against a REAL Valkey (`YADGAR_TEST_VALKEY`; unset is a failure, never a
//! skip). Each case has its own namespace except the metric case, which needs
//! the production namespace `tag` for the metric's name and is the only case
//! here that uses it.

mod support;

use std::sync::OnceLock;
use std::time::Duration;

use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};
use support::read_cache::{connected, namespace, unreachable, Vocab};
use tonic::Request;
use yadgar_tag::pb::yadgar::tagapi::v1 as api;
use yadgar_tag::pb::yadgar::tagapi::v1::tag_service_server::TagService;
use yadgar_tag::service::{Tag, GATEWAY_CALLER};

/// Longer than the write bound (`TAG_CACHE_TIMEOUT_MS` 250 in the rig).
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

fn alias(id: &str, canonical: &str) -> Request<api::AliasTagRequest> {
    Request::new(api::AliasTagRequest {
        idempotency: None,
        scope: None,
        id: id.to_owned(),
        canonical_urn: canonical.to_owned(),
        expect_version: 1,
    })
}

/// The ids of the first expansion.
async fn expanded(tag: &Tag, names: &[String]) -> Vec<String> {
    let answer = tag.expand_tags(expand(names)).await.expect("expand");
    let first = answer.into_inner().expansions.remove(0);
    first.ids.map(|set| set.ids).unwrap_or_default()
}

/// Read once (a miss, written), and again (a hit): the entry is cached.
async fn cache_expansion(tag: &Tag, vocab: &Vocab, names: &[String]) -> Vec<String> {
    let before = vocab.calls().expand;
    let ids = expanded(tag, names).await;
    tokio::time::sleep(SETTLE).await;
    assert_eq!(expanded(tag, names).await, ids);
    assert_eq!(vocab.calls().expand, before + 1, "the expansion is cached");
    ids
}

#[tokio::test]
async fn an_alias_makes_the_next_expand_reach_tag_db_and_see_the_alias() {
    let vocab = Vocab::new();
    let (tag, _) = vocab.tag(connected(&namespace(), 300).await).await;
    let decision = vocab.name("decision");
    let decisions = vocab.name("decisions");
    let names = vec![decision.clone()];

    let ids = cache_expansion(&tag, &vocab, &names).await;
    assert_eq!(ids, vec![vocab.id(&decision)]);

    tag.alias_tag_as(
        Some(GATEWAY_CALLER),
        alias(&vocab.id(&decisions), &vocab.id(&decision)),
    )
    .await
    .expect("the alias answers OK");

    let after = expanded(&tag, &names).await;
    assert_eq!(vocab.calls().expand, 2, "the next read reached tag-db");
    assert!(
        after.contains(&vocab.id(&decisions)),
        "the answer holds the alias: {after:?}"
    );
}

/// THE CURATION CALLER (ADR-1809): a curation call from another module's
/// leaf is refused before `tag-db` and bumps no epoch, so the cached
/// expansion is still served.
#[tokio::test]
async fn a_refused_curation_caller_bumps_no_epoch() {
    let vocab = Vocab::new();
    let (tag, _) = vocab.tag(connected(&namespace(), 300).await).await;
    let decision = vocab.name("decision");
    let decisions = vocab.name("decisions");
    let names = vec![decision.clone()];
    cache_expansion(&tag, &vocab, &names).await;

    let refused = tag
        .alias_tag_as(
            Some("memory-caller"),
            alias(&vocab.id(&decisions), &vocab.id(&decision)),
        )
        .await
        .expect_err("memory-caller may not curate");
    assert_eq!(refused.code(), tonic::Code::PermissionDenied);

    expanded(&tag, &names).await;
    assert_eq!(vocab.calls().curation, 0, "the refusal reached no store");
    assert_eq!(
        vocab.calls().expand,
        1,
        "the epoch did not move, so the expansion is still cached"
    );
}

#[tokio::test]
async fn a_promote_or_retire_makes_the_next_batch_get_of_the_row_reach_tag_db() {
    let vocab = Vocab::new();
    let (tag, _) = vocab.tag(connected(&namespace(), 300).await).await;
    let ids = vec![vocab.id(&vocab.name("decision"))];
    let status = |answer: api::BatchGetTagsResponse| answer.tags[0].status;

    let proposed = status(
        tag.batch_get_tags(batch(&ids))
            .await
            .expect("read")
            .into_inner(),
    );
    tokio::time::sleep(SETTLE).await;
    tag.batch_get_tags(batch(&ids)).await.expect("hit");
    assert_eq!(vocab.calls().batch, 1, "the row is cached");

    tag.promote_tag_as(
        Some(GATEWAY_CALLER),
        Request::new(api::PromoteTagRequest {
            idempotency: None,
            scope: None,
            id: ids[0].clone(),
            expect_version: 1,
        }),
    )
    .await
    .expect("the promote answers OK");
    let promoted = status(
        tag.batch_get_tags(batch(&ids))
            .await
            .expect("read")
            .into_inner(),
    );
    assert_eq!(
        vocab.calls().batch,
        2,
        "the read after a promote reached tag-db"
    );
    assert_ne!(promoted, proposed);

    tokio::time::sleep(SETTLE).await;
    tag.batch_get_tags(batch(&ids)).await.expect("hit");
    assert_eq!(vocab.calls().batch, 2, "the promoted row is cached again");

    tag.retire_tag_as(
        Some(GATEWAY_CALLER),
        Request::new(api::RetireTagRequest {
            idempotency: None,
            scope: None,
            id: ids[0].clone(),
            expect_version: 2,
        }),
    )
    .await
    .expect("the retire answers OK");
    let retired = status(
        tag.batch_get_tags(batch(&ids))
            .await
            .expect("read")
            .into_inner(),
    );
    assert_eq!(
        vocab.calls().batch,
        3,
        "the read after a retire reached tag-db"
    );
    assert_ne!(retired, promoted);
}

#[tokio::test]
async fn an_alias_through_one_replica_reaches_the_other_replicas_next_read() {
    let vocab = Vocab::new();
    let ns = namespace();
    let (replica_a, port) = vocab.tag(connected(&ns, 300).await).await;
    // Replica B: its own cache client and its own channel, sharing only the
    // store (D18: no in-process signal) and tag-db.
    let replica_b = vocab.tag_at(port, connected(&ns, 300).await).await;
    let decision = vocab.name("decision");
    let decisions = vocab.name("decisions");
    let names = vec![decision.clone()];

    cache_expansion(&replica_a, &vocab, &names).await;
    expanded(&replica_b, &names).await;
    assert_eq!(
        vocab.calls().expand,
        1,
        "replica B is served the cached answer"
    );

    replica_a
        .alias_tag_as(
            Some(GATEWAY_CALLER),
            alias(&vocab.id(&decisions), &vocab.id(&decision)),
        )
        .await
        .expect("the alias answers OK");

    let after = expanded(&replica_b, &names).await;
    assert_eq!(
        vocab.calls().expand,
        2,
        "replica B's next read reached tag-db"
    );
    assert!(after.contains(&vocab.id(&decisions)));
}

/// The process-wide recorder. `snapshot` drains counters, so a snapshot
/// taken before the action leaves the next one holding the action's count.
fn recorder() -> &'static Snapshotter {
    static SNAPSHOTTER: OnceLock<Snapshotter> = OnceLock::new();
    SNAPSHOTTER.get_or_init(|| {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        metrics::set_global_recorder(recorder).expect("the only recorder in this binary");
        snapshotter
    })
}

fn counter(snapshotter: &Snapshotter, name: &str) -> u64 {
    snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .filter(|(key, ..)| key.key().name() == name)
        .map(|(.., value)| match value {
            DebugValue::Counter(n) => n,
            _ => 0,
        })
        .sum()
}

#[tokio::test]
async fn a_failed_bump_answers_ok_is_counted_and_the_ttl_bounds_the_stale_answer() {
    const TTL_SECONDS: u64 = 1;
    let snapshotter = recorder();
    let vocab = Vocab::new();
    // The reader: the real store, the production namespace, a 1 s TTL.
    let (reader, port) = vocab.tag(connected("tag", TTL_SECONDS).await).await;
    // The writer: the same namespace, a store it cannot reach, so its bump
    // fails after tag-db has committed the alias.
    let writer = vocab.tag_at(port, unreachable("tag").await).await;
    let decision = vocab.name("decision");
    let decisions = vocab.name("decisions");
    let names = vec![decision.clone()];

    let cached = cache_expansion(&reader, &vocab, &names).await;
    counter(snapshotter, "yadgar_tag_cache_epoch_bump_failures_total");

    writer
        .alias_tag_as(
            Some(GATEWAY_CALLER),
            alias(&vocab.id(&decisions), &vocab.id(&decision)),
        )
        .await
        .expect("a failed bump still answers OK");
    assert_eq!(
        counter(snapshotter, "yadgar_tag_cache_epoch_bump_failures_total"),
        1,
        "the failed bump is counted once"
    );

    // No bump reached the store, so the stale answer is still served...
    assert_eq!(expanded(&reader, &names).await, cached);
    assert_eq!(vocab.calls().expand, 1);

    // ...until the TTL (plus the write bound) has passed.
    tokio::time::sleep(Duration::from_secs(TTL_SECONDS) + SETTLE).await;
    let after = expanded(&reader, &names).await;
    assert_eq!(vocab.calls().expand, 2, "the expired entry is not served");
    assert!(after.contains(&vocab.id(&decisions)));
}

/// N1 (a): the bump comes AFTER the commit. The alias is held inside tag-db
/// before it commits, and a read runs meanwhile. An implementation that
/// bumped before forwarding would let that read cache the pre-alias answer
/// at the new token, and the read after the commit would hit it.
#[tokio::test]
async fn a_read_while_a_curation_write_is_uncommitted_does_not_survive_its_commit() {
    let vocab = Vocab::new();
    let (tag, _) = vocab.tag(connected(&namespace(), 300).await).await;
    let tag = std::sync::Arc::new(tag);
    let decision = vocab.name("decision");
    let decisions = vocab.name("decisions");
    let names = vec![decision.clone()];

    let gate = vocab.gate_alias();
    let writer = {
        let tag = tag.clone();
        let request = alias(&vocab.id(&decisions), &vocab.id(&decision));
        tokio::spawn(async move { tag.alias_tag_as(Some(GATEWAY_CALLER), request).await })
    };
    gate.arrived.notified().await;

    // While the alias is uncommitted: a miss, written at the current token.
    let during = expanded(&tag, &names).await;
    assert!(!during.contains(&vocab.id(&decisions)));
    tokio::time::sleep(SETTLE).await;

    gate.release.notify_one();
    writer.await.unwrap().expect("the alias answers OK");

    let before = vocab.calls().expand;
    let after = expanded(&tag, &names).await;
    assert_eq!(
        vocab.calls().expand,
        before + 1,
        "the read after the commit reached tag-db"
    );
    assert!(after.contains(&vocab.id(&decisions)), "{after:?}");
}

/// N1 (b): the token is taken BEFORE the fetch. A read is held inside tag-db
/// after it has read the old vocabulary, and a curation write commits and
/// bumps meanwhile. An implementation that read the token after the fetch
/// would write the old answer at the new token, and the next read would hit
/// it; with the token taken first, the entry lands stale.
#[tokio::test]
async fn a_read_fetched_before_a_bump_is_not_served_after_it() {
    let vocab = Vocab::new();
    let (tag, _) = vocab.tag(connected(&namespace(), 300).await).await;
    let tag = std::sync::Arc::new(tag);
    let decision = vocab.name("decision");
    let decisions = vocab.name("decisions");
    let names = vec![decision.clone()];

    let gate = vocab.gate_expand();
    let reader = {
        let tag = tag.clone();
        let names = names.clone();
        tokio::spawn(async move { expanded(&tag, &names).await })
    };
    gate.arrived.notified().await;

    tag.alias_tag_as(
        Some(GATEWAY_CALLER),
        alias(&vocab.id(&decisions), &vocab.id(&decision)),
    )
    .await
    .expect("the alias answers OK");

    gate.release.notify_one();
    let old = reader.await.unwrap();
    assert!(
        !old.contains(&vocab.id(&decisions)),
        "the held read saw the old vocabulary"
    );
    tokio::time::sleep(SETTLE).await;

    let before = vocab.calls().expand;
    let after = expanded(&tag, &names).await;
    assert_eq!(vocab.calls().expand, before + 1, "the next read must miss");
    assert!(after.contains(&vocab.id(&decisions)), "{after:?}");
}

/// N2: a curation call whose outcome is unknown still bumps. The alias is
/// held in tag-db past the caller's deadline, so `tag` cuts the call and
/// answers DEADLINE_EXCEEDED; the write may have committed, so the cached
/// answer must not be served again.
#[tokio::test]
async fn a_curation_cut_by_the_callers_deadline_still_bumps() {
    let vocab = Vocab::new();
    let (tag, _) = vocab.tag(connected(&namespace(), 300).await).await;
    let decision = vocab.name("decision");
    let decisions = vocab.name("decisions");
    let names = vec![decision.clone()];

    cache_expansion(&tag, &vocab, &names).await;

    let gate = vocab.gate_alias();
    let mut request = alias(&vocab.id(&decisions), &vocab.id(&decision));
    request
        .metadata_mut()
        .insert("grpc-timeout", "500m".parse().unwrap());
    let status = tag
        .alias_tag_as(Some(GATEWAY_CALLER), request)
        .await
        .expect_err("the caller's deadline cuts the held alias");
    assert_eq!(status.code(), tonic::Code::DeadlineExceeded);

    let before = vocab.calls().expand;
    expanded(&tag, &names).await;
    assert_eq!(
        vocab.calls().expand,
        before + 1,
        "the unknown outcome bumped the epoch"
    );
    gate.release.notify_one();
}
