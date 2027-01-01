//! `TagService` over a fake `tag-db` (plans/the-tag-module.md, S6).
//!
//! Each test names the S6 criterion it holds. The real handlers are wired to a
//! fake `tag-db` served on loopback (`tests/support/fake_db.rs`), so the codec,
//! the trailers and the `Status` round trip are exercised, not stubbed. The
//! deadline criterion is in `tests/deadline.rs`, the dependency criterion in
//! `tests/assembly.rs`, and the pure normalisation rules in
//! `tests/normalise.rs`.

mod support;

use std::time::Duration;

use support::fake_db::{id_of, serve, tag_at, wire, Script};
use tonic::{Code, Request};
use yadgar_tag::pb::yadgar::common::v1 as common;
use yadgar_tag::pb::yadgar::tag::v1 as db;
use yadgar_tag::pb::yadgar::tagapi::v1 as api;
use yadgar_tag::pb::yadgar::tagapi::v1::tag_service_server::TagService;
use yadgar_tag::service::GATEWAY_CALLER;

fn key(k: &str) -> Option<common::Idempotency> {
    Some(common::Idempotency { key: k.to_string() })
}

fn scope() -> Option<common::Scope> {
    Some(common::Scope {
        user_id: "yadgar:user:0193-the-caller".into(),
        project_id: "yadgar:project:0193-the-project".into(),
        request_id: "req-7".into(),
        ..Default::default()
    })
}

fn strings(items: &[&str]) -> Vec<String> {
    items.iter().map(|s| s.to_string()).collect()
}

/// A writing `ResolveTags` with key `k`.
fn resolve(tags: &[&str], k: &str) -> Request<api::ResolveTagsRequest> {
    Request::new(api::ResolveTagsRequest {
        idempotency: key(k),
        scope: scope(),
        tags: strings(tags),
        reject_unknown: false,
    })
}

// ---------------------------------------------------------------------------
// ResolveTags: normalisation, the collapse and `submitted`.
// ---------------------------------------------------------------------------

/// S6: `ResolveTags([" Decision "], key k1)` sends `["decision"]` with
/// `reject_unknown=false`, `allow_propose` unset (ADR-1621) and key `k1`, and
/// the response's `submitted` is `" Decision "`.
#[tokio::test]
#[allow(deprecated)] // reads `allow_propose` to prove it is never set.
async fn a_resolve_sends_the_normalised_name_and_the_key_and_answers_the_spelling_sent() {
    let (tag, seen) = wire(Script::default()).await;

    let answer = tag
        .resolve_tags(resolve(&[" Decision "], "k1"))
        .await
        .expect("a valid writing call")
        .into_inner();

    let seen = seen.lock().unwrap();
    assert_eq!(seen.resolve.len(), 1);
    let sent = &seen.resolve[0];
    assert_eq!(sent.tags, ["decision"]);
    assert!(!sent.reject_unknown);
    assert!(
        !sent.allow_propose,
        "allow_propose is ignored and never set"
    );
    assert_eq!(
        sent.idempotency.as_ref().map(|i| i.key.as_str()),
        Some("k1")
    );
    assert_eq!(sent.scope, scope(), "the scope is forwarded as sent");
    assert_eq!(answer.tags.len(), 1);
    assert_eq!(answer.tags[0].submitted, " Decision ");
}

/// S6: `ResolveTags(["Foo","foo"])`: tag-db receives `["foo"]` once, and the
/// response has one entry with `submitted:"Foo"`.
#[tokio::test]
async fn two_spellings_of_one_name_reach_tag_db_once_and_answer_the_first() {
    let (tag, seen) = wire(Script::default()).await;

    let answer = tag
        .resolve_tags(resolve(&["Foo", "foo"], "k1"))
        .await
        .expect("a valid writing call")
        .into_inner();

    let seen = seen.lock().unwrap();
    assert_eq!(seen.resolve.len(), 1);
    assert_eq!(seen.resolve[0].tags, ["foo"]);
    assert_eq!(answer.tags.len(), 1);
    assert_eq!(answer.tags[0].submitted, "Foo");
}

/// S6: a no-break space and a tab around `Ledger-698`: tag-db receives
/// `["ledger-698"]`. The trim removes Unicode white space.
#[tokio::test]
async fn the_trim_removes_unicode_white_space_before_tag_db_sees_the_name() {
    let (tag, seen) = wire(Script::default()).await;

    tag.resolve_tags(resolve(&["\u{00a0}Ledger-698\t"], "k1"))
        .await
        .expect("a valid writing call");

    assert_eq!(seen.lock().unwrap().resolve[0].tags, ["ledger-698"]);
}

/// S6: a 64-character tag reaches tag-db; a 65-character tag is refused
/// `INVALID_ARGUMENT`.
#[tokio::test]
async fn sixty_four_characters_reach_tag_db_and_sixty_five_are_refused() {
    let (tag, seen) = wire(Script::default()).await;
    let sixty_four = "a".repeat(64);
    let sixty_five = "a".repeat(65);

    tag.resolve_tags(resolve(&[&sixty_four], "k1"))
        .await
        .expect("64 characters are allowed");
    let refused = tag
        .resolve_tags(resolve(&[&sixty_five], "k2"))
        .await
        .expect_err("65 characters are refused");

    assert_eq!(refused.code(), Code::InvalidArgument);
    let seen = seen.lock().unwrap();
    assert_eq!(
        seen.resolve.len(),
        1,
        "only the 64-character call reaches tag-db"
    );
    assert_eq!(seen.resolve[0].tags, [sixty_four]);
}

/// S6: 33 entries, each `"a"`, are refused `INVALID_ARGUMENT` and tag-db is not
/// called (the limit counts entries before the collapse). 32 distinct entries
/// `"t1"` to `"t32"` all reach tag-db.
#[tokio::test]
async fn thirty_three_entries_are_refused_and_thirty_two_reach_tag_db() {
    let (tag, seen) = wire(Script::default()).await;

    let refused = tag
        .resolve_tags(resolve(&["a"; 33], "k1"))
        .await
        .expect_err("33 entries are refused, though they collapse to one");
    assert_eq!(refused.code(), Code::InvalidArgument);
    assert_eq!(seen.lock().unwrap().calls(), 0, "tag-db is not called");

    let thirty_two: Vec<String> = (1..=32).map(|n| format!("t{n}")).collect();
    let refs: Vec<&str> = thirty_two.iter().map(String::as_str).collect();
    tag.resolve_tags(resolve(&refs, "k2"))
        .await
        .expect("32 entries are allowed");
    assert_eq!(seen.lock().unwrap().resolve[0].tags, thirty_two);
}

/// S6: `ResolveTags(["ok","a b"])` is refused `INVALID_ARGUMENT` with a message
/// that contains `a b`, and tag-db is not called.
#[tokio::test]
async fn one_invalid_name_refuses_the_call_naming_it_before_tag_db() {
    let (tag, seen) = wire(Script::default()).await;

    let refused = tag
        .resolve_tags(resolve(&["ok", "a b"], "k1"))
        .await
        .expect_err("a space is outside the charset");

    assert_eq!(refused.code(), Code::InvalidArgument);
    assert!(refused.message().contains("a b"), "{}", refused.message());
    assert_eq!(seen.lock().unwrap().calls(), 0, "tag-db is not called");
}

/// ADR-1624: "No underscore is allowed."
#[tokio::test]
async fn an_underscore_is_refused_before_tag_db() {
    let (tag, seen) = wire(Script::default()).await;

    let refused = tag
        .resolve_tags(resolve(&["a_b"], "k1"))
        .await
        .expect_err("an underscore is outside the charset");

    assert_eq!(refused.code(), Code::InvalidArgument);
    assert!(refused.message().contains("a_b"), "{}", refused.message());
    assert_eq!(seen.lock().unwrap().calls(), 0);
}

/// S6: `""` or `"   "` is refused `INVALID_ARGUMENT`.
#[tokio::test]
async fn an_empty_tag_is_refused() {
    let (tag, seen) = wire(Script::default()).await;

    for empty in ["", "   "] {
        let refused = tag
            .resolve_tags(resolve(&[empty], "k1"))
            .await
            .expect_err("an empty tag is refused");
        assert_eq!(refused.code(), Code::InvalidArgument, "{empty:?}");
    }
    assert_eq!(seen.lock().unwrap().calls(), 0);
}

// ---------------------------------------------------------------------------
// ResolveTags: the key (ADR-1643, ADR-1795).
// ---------------------------------------------------------------------------

/// S6: `reject_unknown=true` and no key: tag-db receives `reject_unknown=true`
/// and an empty key, and the call is not refused for the missing key
/// (ADR-1795, OR2 (a)).
#[tokio::test]
async fn a_read_only_resolve_needs_no_key() {
    let (tag, seen) = wire(Script::default()).await;

    tag.resolve_tags(Request::new(api::ResolveTagsRequest {
        idempotency: None,
        scope: scope(),
        tags: strings(&["decision"]),
        reject_unknown: true,
    }))
    .await
    .expect("a read-only call may omit the key");

    let seen = seen.lock().unwrap();
    assert_eq!(seen.resolve.len(), 1);
    assert!(seen.resolve[0].reject_unknown);
    assert_eq!(
        seen.resolve[0]
            .idempotency
            .as_ref()
            .map_or("", |i| i.key.as_str()),
        "",
        "tag-db receives an empty key"
    );
}

/// S6: `reject_unknown=false` and an empty key is refused `INVALID_ARGUMENT`,
/// and tag-db is not called. An absent `idempotency` is the same thing.
#[tokio::test]
async fn a_writing_resolve_without_a_key_is_refused_before_tag_db() {
    let (tag, seen) = wire(Script::default()).await;

    for idempotency in [key(""), None] {
        let refused = tag
            .resolve_tags(Request::new(api::ResolveTagsRequest {
                idempotency: idempotency.clone(),
                scope: scope(),
                tags: strings(&["decision"]),
                reject_unknown: false,
            }))
            .await
            .expect_err("a writing call needs a key");
        assert_eq!(refused.code(), Code::InvalidArgument, "{idempotency:?}");
        assert!(
            refused.message().contains("ADR-1643"),
            "{}",
            refused.message()
        );
    }
    assert_eq!(seen.lock().unwrap().calls(), 0, "tag-db is not called");
}

/// S6: `ResolveTags(["Decision"], key k1)` and then `ResolveTags(["decision"],
/// key k1)`: tag-db receives the same `["decision"]` and key `k1` both times,
/// and the second response's `submitted` is `"decision"`.
#[tokio::test]
async fn a_retry_that_changes_only_the_spelling_sends_the_same_payload() {
    let (tag, seen) = wire(Script::default()).await;

    let first = tag
        .resolve_tags(resolve(&["Decision"], "k1"))
        .await
        .expect("first")
        .into_inner();
    let second = tag
        .resolve_tags(resolve(&["decision"], "k1"))
        .await
        .expect("second")
        .into_inner();

    let seen = seen.lock().unwrap();
    assert_eq!(seen.resolve.len(), 2);
    assert_eq!(seen.resolve[0].tags, seen.resolve[1].tags);
    assert_eq!(seen.resolve[0].tags, ["decision"]);
    assert_eq!(seen.resolve[0].idempotency, key("k1"));
    assert_eq!(seen.resolve[1].idempotency, key("k1"));
    assert_eq!(first.tags[0].submitted, "Decision");
    assert_eq!(second.tags[0].submitted, "decision");
}

// ---------------------------------------------------------------------------
// ResolveTags: the ids (ADR-1796).
// ---------------------------------------------------------------------------

/// S6: given tag-db answering with `id` values, tag returns each
/// `ResolvedTag.id` unchanged, and for `[" Decision "]` the response is
/// `[{submitted:" Decision ", canonical:"decision", status:CANONICAL,
/// substituted:false, id:<id:decision>}]`.
#[tokio::test]
async fn the_ids_tag_db_answers_reach_the_caller_unchanged() {
    const ID_DECISION: &str = "yadgar:tag:2b7c0c55-5a8e-5d2f-9a51-3c5e0d9f8a10";
    let (tag, _) = wire(Script {
        resolve: Some(Ok(db::ResolveTagsResponse {
            tags: vec![db::ResolvedTag {
                submitted: "decision".into(),
                canonical: "decision".into(),
                status: db::TagStatus::Canonical as i32,
                substituted: false,
                id: ID_DECISION.into(),
            }],
        })),
        ..Default::default()
    })
    .await;

    let answer = tag
        .resolve_tags(resolve(&[" Decision "], "k1"))
        .await
        .expect("a valid writing call")
        .into_inner();

    assert_eq!(
        answer.tags,
        [db::ResolvedTag {
            submitted: " Decision ".into(),
            canonical: "decision".into(),
            status: db::TagStatus::Canonical as i32,
            substituted: false,
            id: ID_DECISION.into(),
        }]
    );
}

/// The `submitted` restoration pairs by position, so each spelling gets its
/// own id back, and an alias substitution passes through.
#[tokio::test]
async fn each_spelling_is_paired_with_its_own_answer() {
    let (tag, _) = wire(Script::default()).await;

    let answer = tag
        .resolve_tags(resolve(&["B", "a", "b", "C"], "k1"))
        .await
        .expect("a valid writing call")
        .into_inner();

    let pairs: Vec<(&str, &str)> = answer
        .tags
        .iter()
        .map(|t| (t.submitted.as_str(), t.id.as_str()))
        .collect();
    assert_eq!(
        pairs,
        [
            ("B", id_of("b").as_str()),
            ("a", id_of("a").as_str()),
            ("C", id_of("c").as_str()),
        ]
    );
}

/// A tag-db that answers a different number of tags than it was sent breaks
/// the contract. tag refuses `INTERNAL` rather than pair spellings wrongly.
#[tokio::test]
async fn an_answer_of_the_wrong_length_is_internal() {
    let (tag, _) = wire(Script {
        resolve: Some(Ok(db::ResolveTagsResponse { tags: vec![] })),
        ..Default::default()
    })
    .await;

    let refused = tag
        .resolve_tags(resolve(&["decision"], "k1"))
        .await
        .expect_err("a short answer cannot be paired");
    assert_eq!(refused.code(), Code::Internal);
}

// ---------------------------------------------------------------------------
// BatchGetTags and ExpandTags (ADR-1796, ADR-1799).
// ---------------------------------------------------------------------------

/// S6: `BatchGetTags([<id:decision>])`: tag forwards the ids unchanged and
/// returns tag-db's answer unchanged.
#[tokio::test]
async fn batch_get_forwards_the_ids_and_returns_the_answer_unchanged() {
    let ids = strings(&["yadgar:tag:decision-id", "yadgar:tag:gone"]);
    let stored = db::Tag {
        meta: Some(common::Meta {
            id: "yadgar:tag:decision-id".into(),
            version: 3,
            ..Default::default()
        }),
        name: "decision".into(),
        status: db::TagStatus::Canonical as i32,
        usage_count: 9,
        is_reserved: true,
        ..Default::default()
    };
    let (tag, seen) = wire(Script {
        batch: Some(Ok(db::BatchGetTagsResponse {
            tags: vec![stored.clone()],
            unknown_ids: strings(&["yadgar:tag:gone"]),
        })),
        ..Default::default()
    })
    .await;

    let answer = tag
        .batch_get_tags(Request::new(api::BatchGetTagsRequest {
            scope: scope(),
            ids: ids.clone(),
        }))
        .await
        .expect("valid ids")
        .into_inner();

    let seen = seen.lock().unwrap();
    assert_eq!(seen.batch.len(), 1);
    assert_eq!(seen.batch[0].ids, ids);
    assert_eq!(seen.batch[0].scope, scope());
    assert_eq!(answer.tags, [stored]);
    assert_eq!(answer.unknown_ids, ["yadgar:tag:gone"]);
}

/// S6: 501 ids, or an id that does not start with `yadgar:tag:`, are refused
/// `INVALID_ARGUMENT` and tag-db is not called. 500 ids pass.
#[tokio::test]
async fn batch_get_refuses_501_ids_or_a_foreign_id_before_tag_db() {
    let (tag, seen) = wire(Script::default()).await;
    let batch = |ids: Vec<String>| {
        Request::new(api::BatchGetTagsRequest {
            scope: scope(),
            ids,
        })
    };

    let five_hundred_one: Vec<String> = (0..501).map(|n| format!("yadgar:tag:{n}")).collect();
    let refused = tag
        .batch_get_tags(batch(five_hundred_one.clone()))
        .await
        .expect_err("501 ids are refused");
    assert_eq!(refused.code(), Code::InvalidArgument);

    let refused = tag
        .batch_get_tags(batch(strings(&["yadgar:tag:ok", "yadgar:task:not-a-tag"])))
        .await
        .expect_err("a foreign id is refused");
    assert_eq!(refused.code(), Code::InvalidArgument);
    assert!(
        refused.message().contains("yadgar:task:not-a-tag"),
        "{}",
        refused.message()
    );
    assert_eq!(seen.lock().unwrap().calls(), 0, "tag-db is not called");

    tag.batch_get_tags(batch(five_hundred_one[..500].to_vec()))
        .await
        .expect("500 ids are allowed");
    assert_eq!(seen.lock().unwrap().batch[0].ids.len(), 500);
}

/// S6: `ExpandTags([" Decision ","decision","Ledger-1"])`: tag-db receives
/// `ExpandTags(["decision","ledger-1"])` and the answer passes through
/// unchanged.
#[tokio::test]
async fn expand_normalises_the_names_and_returns_the_answer_unchanged() {
    let expansions = vec![
        db::TagExpansion {
            name: "decision".into(),
            canonical_id: "yadgar:tag:decision-id".into(),
            ids: Some(db::TagIdSet {
                ids: strings(&["yadgar:tag:decision-id", "yadgar:tag:decisions-id"]),
            }),
        },
        db::TagExpansion {
            name: "ledger-1".into(),
            canonical_id: String::new(),
            ids: Some(db::TagIdSet::default()),
        },
    ];
    let (tag, seen) = wire(Script {
        expand: Some(Ok(db::ExpandTagsResponse {
            expansions: expansions.clone(),
        })),
        ..Default::default()
    })
    .await;

    let answer = tag
        .expand_tags(Request::new(api::ExpandTagsRequest {
            scope: scope(),
            tags: strings(&[" Decision ", "decision", "Ledger-1"]),
        }))
        .await
        .expect("valid names")
        .into_inner();

    let seen = seen.lock().unwrap();
    assert_eq!(seen.expand.len(), 1);
    assert_eq!(seen.expand[0].tags, ["decision", "ledger-1"]);
    assert_eq!(seen.expand[0].scope, scope());
    assert_eq!(answer.expansions, expansions);
}

/// S6: `ExpandTags(["a b"])` or 33 names are refused `INVALID_ARGUMENT` and
/// tag-db is not called. No name at all is refused too (error table).
#[tokio::test]
async fn expand_refuses_an_invalid_name_too_many_or_none_before_tag_db() {
    let (tag, seen) = wire(Script::default()).await;
    let expand = |tags: Vec<String>| {
        Request::new(api::ExpandTagsRequest {
            scope: scope(),
            tags,
        })
    };

    for tags in [strings(&["a b"]), vec!["a".to_string(); 33], vec![]] {
        let refused = tag
            .expand_tags(expand(tags.clone()))
            .await
            .expect_err("refused");
        assert_eq!(
            refused.code(),
            Code::InvalidArgument,
            "{} names",
            tags.len()
        );
    }
    assert_eq!(seen.lock().unwrap().calls(), 0, "tag-db is not called");
}

// ---------------------------------------------------------------------------
// tag-db unreachable (ADR-1644, ADR-1795).
// ---------------------------------------------------------------------------

/// S6: given tag-db unreachable, `ResolveTags` returns `UNAVAILABLE`.
///
/// Measured rather than assumed: a port nothing listens on, dialled through the
/// same `upstream::connect` the binary uses. The port is taken by binding and
/// released, so no server holds it when the call is made.
#[tokio::test]
async fn an_unreachable_tag_db_answers_unavailable() {
    let closed = {
        let probe = std::net::TcpListener::bind("127.0.0.1:0").expect("a loopback port");
        probe.local_addr().expect("bound").port()
    };
    let tag = tag_at(closed).await;

    let refused = tokio::time::timeout(
        Duration::from_secs(10),
        tag.resolve_tags(resolve(&["decision"], "memory:k1")),
    )
    .await
    .expect("the call must end well inside the ceiling")
    .expect_err("nothing answers");

    assert_eq!(refused.code(), Code::Unavailable, "{refused:?}");
}

// ---------------------------------------------------------------------------
// ListTags and the curation RPCs: forwarded unchanged.
// ---------------------------------------------------------------------------

fn meta(id: &str, version: u64) -> Option<common::Meta> {
    Some(common::Meta {
        id: id.into(),
        version,
        updated_by: "yadgar:user:0193-the-curator".into(),
        ..Default::default()
    })
}

/// S6: `RetireTag(id, expect_version 3, key k2)` reaches tag-db with id, `3`
/// and `k2`, and a tag-db answer `FAILED_PRECONDITION` with message `version
/// mismatch` reaches the caller as `FAILED_PRECONDITION` with that message.
#[tokio::test]
async fn retire_forwards_its_fields_and_tag_db_s_refusal_unchanged() {
    let (tag, seen) = wire(Script {
        retire: Some(Err((Code::FailedPrecondition, "version mismatch".into()))),
        ..Default::default()
    })
    .await;

    let refused = tag
        .retire_tag_as(
            Some(GATEWAY_CALLER),
            Request::new(api::RetireTagRequest {
                idempotency: key("k2"),
                scope: scope(),
                id: "yadgar:tag:retire-me".into(),
                expect_version: 3,
            }),
        )
        .await
        .expect_err("tag-db refused");

    assert_eq!(refused.code(), Code::FailedPrecondition);
    assert_eq!(refused.message(), "version mismatch");
    let seen = seen.lock().unwrap();
    assert_eq!(
        seen.retire,
        [db::RetireTagRequest {
            idempotency: key("k2"),
            scope: scope(),
            id: "yadgar:tag:retire-me".into(),
            expect_version: 3,
        }]
    );
}

/// S6: the reason tokens tag-db puts in its messages reach the caller
/// verbatim, so the gateway can map them (ADR-1645).
#[tokio::test]
async fn reason_tokens_reach_the_caller_verbatim() {
    for (code, message) in [
        (
            Code::FailedPrecondition,
            "VERSION_MISMATCH: the tag is at version 4, not 3",
        ),
        (Code::NotFound, "UNKNOWN_TAG: yadgar:tag:nope"),
        (
            Code::InvalidArgument,
            "the same key was sent with a different request",
        ),
        (Code::Aborted, "the write could not be serialised — retry"),
        (Code::Unavailable, "no connection was free in time — retry"),
        (Code::Internal, "storage error"),
    ] {
        let (tag, _) = wire(Script {
            promote: Some(Err((code, message.into()))),
            ..Default::default()
        })
        .await;
        let refused = tag
            .promote_tag_as(
                Some(GATEWAY_CALLER),
                Request::new(api::PromoteTagRequest {
                    idempotency: key("k3"),
                    scope: scope(),
                    id: "yadgar:tag:x".into(),
                    expect_version: 3,
                }),
            )
            .await
            .expect_err("tag-db refused");
        assert_eq!(refused.code(), code);
        assert_eq!(refused.message(), message);
    }
}

/// S6: `PromoteTag` forwards its fields and returns tag-db's answer unchanged.
#[tokio::test]
async fn promote_forwards_its_fields_and_the_answer_unchanged() {
    let (tag, seen) = wire(Script {
        promote: Some(Ok(db::PromoteTagResponse {
            meta: meta("yadgar:tag:p", 4),
        })),
        ..Default::default()
    })
    .await;
    let sent = api::PromoteTagRequest {
        idempotency: key("k4"),
        scope: scope(),
        id: "yadgar:tag:p".into(),
        expect_version: 3,
    };

    let answer = tag
        .promote_tag_as(Some(GATEWAY_CALLER), Request::new(sent))
        .await
        .expect("promoted")
        .into_inner();

    assert_eq!(answer.meta, meta("yadgar:tag:p", 4));
    assert_eq!(
        seen.lock().unwrap().promote,
        [db::PromoteTagRequest {
            idempotency: key("k4"),
            scope: scope(),
            id: "yadgar:tag:p".into(),
            expect_version: 3,
        }]
    );
}

/// S6: `AliasTag` forwards its fields and returns tag-db's answer unchanged.
#[tokio::test]
async fn alias_forwards_its_fields_and_the_answer_unchanged() {
    let (tag, seen) = wire(Script {
        alias: Some(Ok(db::AliasTagResponse {
            meta: meta("yadgar:tag:decisions", 2),
        })),
        ..Default::default()
    })
    .await;

    let answer = tag
        .alias_tag_as(
            Some(GATEWAY_CALLER),
            Request::new(api::AliasTagRequest {
                idempotency: key("k5"),
                scope: scope(),
                id: "yadgar:tag:decisions".into(),
                canonical_urn: "yadgar:tag:decision".into(),
                expect_version: 1,
            }),
        )
        .await
        .expect("aliased")
        .into_inner();

    assert_eq!(answer.meta, meta("yadgar:tag:decisions", 2));
    assert_eq!(
        seen.lock().unwrap().alias,
        [db::AliasTagRequest {
            idempotency: key("k5"),
            scope: scope(),
            id: "yadgar:tag:decisions".into(),
            canonical_urn: "yadgar:tag:decision".into(),
            expect_version: 1,
        }]
    );
}

/// S6: `ListTags` forwards its fields and returns tag-db's answer unchanged.
#[tokio::test]
async fn list_forwards_its_fields_and_the_answer_unchanged() {
    let page = db::ListTagsResponse {
        tags: vec![db::Tag {
            meta: meta("yadgar:tag:new-one", 0),
            name: "new-one".into(),
            status: db::TagStatus::Proposed as i32,
            usage_count: 2,
            ..Default::default()
        }],
        next_page_token: "page-2".into(),
    };
    let (tag, seen) = wire(Script {
        list: Some(Ok(page.clone())),
        ..Default::default()
    })
    .await;

    let answer = tag
        .list_tags(Request::new(api::ListTagsRequest {
            scope: scope(),
            status: Some(db::TagStatus::Proposed as i32),
            page_size: 7,
            page_token: "page-1".into(),
        }))
        .await
        .expect("listed")
        .into_inner();

    assert_eq!(answer.tags, page.tags);
    assert_eq!(answer.next_page_token, "page-2");
    assert_eq!(
        seen.lock().unwrap().list,
        [db::ListTagsRequest {
            scope: scope(),
            status: Some(db::TagStatus::Proposed as i32),
            page_size: 7,
            page_token: "page-1".into(),
        }]
    );
}

/// A refusal from tag-db on a read passes through unchanged too.
#[tokio::test]
async fn a_read_refusal_passes_through_unchanged() {
    let (port, _) = serve(Script {
        expand: Some(Err((
            Code::ResourceExhausted,
            "the expansion holds more than 256 ids".into(),
        ))),
        ..Default::default()
    })
    .await;
    let tag = tag_at(port).await;

    let refused = tag
        .expand_tags(Request::new(api::ExpandTagsRequest {
            scope: scope(),
            tags: strings(&["decision"]),
        }))
        .await
        .expect_err("tag-db refused");
    assert_eq!(refused.code(), Code::ResourceExhausted);
    assert_eq!(refused.message(), "the expansion holds more than 256 ids");
}

/// A 100 KB tag is refused `INVALID_ARGUMENT` with a short message.
#[tokio::test]
async fn a_huge_tag_is_refused_with_a_short_message() {
    let (tag, seen) = wire(Script::default()).await;
    let huge = format!("{} b", "a".repeat(100 * 1024));

    let refused = tag
        .resolve_tags(resolve(&[&huge], "k1"))
        .await
        .expect_err("refused");

    assert_eq!(refused.code(), Code::InvalidArgument);
    assert!(
        refused.message().len() < 512,
        "{} bytes",
        refused.message().len()
    );
    assert_eq!(seen.lock().unwrap().calls(), 0);
}

/// A tag-db that answers the right number of tags in another order breaks the
/// contract too: each answer's `submitted` must be the name sent at that
/// position. tag refuses `INTERNAL` rather than give a spelling another tag's id.
#[tokio::test]
async fn an_answer_in_another_order_is_internal() {
    let answered = |name: &str| db::ResolvedTag {
        submitted: name.into(),
        canonical: name.into(),
        status: db::TagStatus::Proposed as i32,
        substituted: false,
        id: id_of(name),
    };
    let (tag, _) = wire(Script {
        resolve: Some(Ok(db::ResolveTagsResponse {
            tags: vec![answered("b"), answered("a")],
        })),
        ..Default::default()
    })
    .await;

    let refused = tag
        .resolve_tags(resolve(&["A", "B"], "k1"))
        .await
        .expect_err("a reordered answer cannot be paired");
    assert_eq!(refused.code(), Code::Internal);
}

// ---------------------------------------------------------------------------
// THE CURATION CALLER (tagapi.proto, ADR-1809): the check without a handshake.
// `tests/curation_caller.rs` proves the same through a real mTLS listener.
// ---------------------------------------------------------------------------

/// Each curation RPC through its checked body, as caller `caller`.
async fn curate_as(
    tag: &yadgar_tag::service::Tag,
    caller: Option<&str>,
) -> Vec<(&'static str, Result<(), tonic::Status>)> {
    let promote = tag
        .promote_tag_as(
            caller,
            Request::new(api::PromoteTagRequest {
                idempotency: key("k-p"),
                scope: scope(),
                id: "yadgar:tag:p".into(),
                expect_version: 1,
            }),
        )
        .await
        .map(drop);
    let alias = tag
        .alias_tag_as(
            caller,
            Request::new(api::AliasTagRequest {
                idempotency: key("k-a"),
                scope: scope(),
                id: "yadgar:tag:decisions".into(),
                canonical_urn: "yadgar:tag:decision".into(),
                expect_version: 1,
            }),
        )
        .await
        .map(drop);
    let retire = tag
        .retire_tag_as(
            caller,
            Request::new(api::RetireTagRequest {
                idempotency: key("k-r"),
                scope: scope(),
                id: "yadgar:tag:r".into(),
                expect_version: 1,
            }),
        )
        .await
        .map(drop);
    vec![
        ("PromoteTag", promote),
        ("AliasTag", alias),
        ("RetireTag", retire),
    ]
}

/// The one admitted caller is the gateway's leaf name, exactly.
#[test]
fn the_admitted_curation_caller_is_the_gateway_s_leaf() {
    assert_eq!(GATEWAY_CALLER, "gateway-caller");
}

/// `gateway-caller` is admitted on all three, and each call reaches tag-db.
#[tokio::test]
async fn the_gateway_s_caller_reaches_tag_db_on_every_curation_rpc() {
    let (tag, seen) = wire(Script::default()).await;
    for (rpc, result) in curate_as(&tag, Some(GATEWAY_CALLER)).await {
        assert!(result.is_ok(), "{rpc}: {result:?}");
    }
    let seen = seen.lock().unwrap();
    assert_eq!(
        (seen.promote.len(), seen.alias.len(), seen.retire.len()),
        (1, 1, 1)
    );
}

/// Every other caller, and no caller, is PERMISSION_DENIED with no tag-db
/// call: another module's leaf, a trailing space, a case variant, a longer
/// name, the empty name and no verified leaf at all.
#[tokio::test]
async fn any_other_curation_caller_is_refused_before_tag_db() {
    let (tag, seen) = wire(Script::default()).await;
    let callers = [
        Some("memory-caller"),
        Some("wiki-caller"),
        Some("seeder-caller"),
        Some("gateway-caller "),
        Some("Gateway-Caller"),
        Some("gateway-caller-2"),
        Some(""),
        None,
    ];
    for caller in callers {
        for (rpc, result) in curate_as(&tag, caller).await {
            let refused = result.expect_err(&format!("{rpc} as {caller:?} must be refused"));
            assert_eq!(
                refused.code(),
                Code::PermissionDenied,
                "{rpc} as {caller:?}"
            );
        }
    }
    assert_eq!(
        seen.lock().unwrap().calls(),
        0,
        "no refused call reaches tag-db"
    );
}

/// A handler called directly carries no peer certificate, so it has no
/// caller and is refused: the gRPC handler reads the name off the handshake,
/// never a default.
#[tokio::test]
async fn a_curation_handler_with_no_handshake_is_refused() {
    let (tag, seen) = wire(Script::default()).await;
    let refused = tag
        .promote_tag(Request::new(api::PromoteTagRequest {
            idempotency: key("k-d"),
            scope: scope(),
            id: "yadgar:tag:p".into(),
            expect_version: 1,
        }))
        .await
        .expect_err("no handshake, no caller");
    assert_eq!(refused.code(), Code::PermissionDenied);
    assert_eq!(seen.lock().unwrap().calls(), 0);
}
