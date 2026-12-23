//! tag S7: the D51 contract-test helper (plans/the-tag-module.md, "S7").
//!
//! Each test plays a tagging module: a write function that dials the stub with
//! its own `TagService` client and keeps its records in a map, and a
//! `read_back` that reads the stored tag field. The variants are the defects
//! the helper exists to catch.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use yadgar_tag_contract::pb::yadgar::common::v1::Idempotency;
use yadgar_tag_contract::pb::yadgar::tag::v1::{ResolvedTag, TagStatus};
use yadgar_tag_contract::pb::yadgar::tagapi::v1::tag_service_client::TagServiceClient;
use yadgar_tag_contract::pb::yadgar::tagapi::v1::ResolveTagsRequest;
use yadgar_tag_contract::{
    assert_unknown_tag_proposed, check_unknown_tag_proposed, seed, Failure, Resolved, Stub, Target,
};

/// The test module's store: record handle to its stored tag field.
type Records = Arc<Mutex<HashMap<u64, Vec<String>>>>;

/// What the write saw: the tag it received and the statuses it returned.
type Seen = Arc<Mutex<Option<(String, Vec<Resolved>)>>>;

/// What a defective module does differently from a correct one.
#[derive(Clone, Copy, PartialEq)]
enum Defect {
    None,
    StoresSubmitted,
    NeverResolves,
    ReturnsNoStatuses,
    UnprefixedKey,
    /// Sends the prefix and nothing after it: no write key at all.
    BarePrefix,
    /// Calls ResolveTags, but not with the tag it writes.
    ResolvesAnotherTag,
    /// Answers PROPOSED with an id ResolveTags never gave: a double's answer.
    ForgesTheId,
}

/// Call the stub's `ResolveTags` as a writer does, with `key`.
async fn resolve(endpoint: String, tags: Vec<String>, key: &str) -> Vec<ResolvedTag> {
    let mut client = TagServiceClient::connect(endpoint)
        .await
        .expect("dial the stub");
    client
        .resolve_tags(ResolveTagsRequest {
            idempotency: Some(Idempotency {
                key: key.to_string(),
            }),
            tags,
            ..Default::default()
        })
        .await
        .expect("ResolveTags")
        .into_inner()
        .tags
}

/// A module's write path: resolve (unless the defect skips it), store, answer.
async fn write(
    records: Records,
    defect: Defect,
    target: Target,
) -> Result<(u64, Vec<Resolved>), String> {
    let submitted = vec![target.tag.clone()];
    let resolved = match defect {
        Defect::NeverResolves => Vec::new(),
        Defect::UnprefixedKey => resolve(target.endpoint, submitted.clone(), "k1").await,
        Defect::BarePrefix => resolve(target.endpoint, submitted.clone(), "memory:").await,
        Defect::ResolvesAnotherTag => {
            resolve(target.endpoint, vec!["another".into()], "memory:k1").await
        }
        _ => resolve(target.endpoint, submitted.clone(), "memory:k1").await,
    };
    let stored = match defect {
        Defect::StoresSubmitted | Defect::NeverResolves => submitted,
        _ => resolved.iter().map(|t| t.id.clone()).collect(),
    };
    let mut records = records.lock().unwrap();
    let handle = records.len() as u64 + 1;
    records.insert(handle, stored);
    let returned = match defect {
        Defect::ReturnsNoStatuses => Vec::new(),
        Defect::NeverResolves => vec![Resolved {
            submitted: target.tag.clone(),
            canonical: target.tag,
            status: TagStatus::Proposed as i32,
            id: String::new(),
        }],
        Defect::ForgesTheId => vec![Resolved {
            id: "yadgar:tag:forged".into(),
            ..Resolved::from(resolved[0].clone())
        }],
        _ => resolved.into_iter().map(Resolved::from).collect(),
    };
    Ok((handle, returned))
}

/// Run the helper against a module with `defect`; return the failure, the tag
/// the write received, and the write's answered ids.
async fn run(defect: Defect) -> (Result<(), Failure>, String, Vec<Resolved>) {
    let records = Records::default();
    let seen: Seen = Arc::default();
    let (w_records, w_seen) = (records.clone(), seen.clone());
    let result = check_unknown_tag_proposed(
        "memory",
        move |target: Target| async move {
            let tag = target.tag.clone();
            let out = write(w_records, defect, target).await;
            if let Ok((_, returned)) = &out {
                *w_seen.lock().unwrap() = Some((tag, returned.clone()));
            }
            out
        },
        move |handle: u64| async move { Ok::<_, String>(records.lock().unwrap()[&handle].clone()) },
    )
    .await;
    let (tag, returned) = seen.lock().unwrap().clone().expect("the write ran");
    (result, tag, returned)
}

/// Criterion 1: a correct module passes.
#[tokio::test]
async fn a_module_that_resolves_and_stores_the_ids_passes() {
    let (result, tag, returned) = run(Defect::None).await;
    assert_eq!(result, Ok(()));
    assert_eq!(returned.len(), 1);
    assert_eq!(returned[0].submitted, tag);
    assert_eq!(returned[0].status, TagStatus::Proposed as i32);
    assert!(returned[0].id.starts_with("yadgar:tag:"));
}

/// Criterion 1, the panicking form a module calls: it returns normally.
#[tokio::test]
async fn assert_form_returns_for_a_correct_module() {
    let records = Records::default();
    let r = records.clone();
    assert_unknown_tag_proposed(
        "memory",
        move |target| write(r, Defect::None, target),
        move |handle: u64| async move { Ok::<_, String>(records.lock().unwrap()[&handle].clone()) },
    )
    .await;
}

/// Criterion 2: storing the submitted strings fails, naming ADR-1796 and the id.
#[tokio::test]
async fn a_module_that_stores_the_submitted_string_fails_naming_adr_1796_and_the_id() {
    let (result, tag, returned) = run(Defect::StoresSubmitted).await;
    let failure = result.expect_err("stored strings must fail");
    let message = failure.to_string();
    let id = &returned[0].id;
    assert!(message.contains("ADR-1796"), "{message}");
    assert!(message.contains(id.as_str()), "{message} lacks {id}");
    assert!(message.contains(&format!("[{tag:?}]")), "{message}");
    assert!(matches!(failure, Failure::StoredTags { .. }));
}

/// Criterion 2, the panicking form: the panic carries the same message.
#[tokio::test]
async fn assert_form_panics_with_the_failure_message() {
    let records = Records::default();
    let r = records.clone();
    let joined = tokio::spawn(assert_unknown_tag_proposed(
        "memory",
        move |target| write(r, Defect::StoresSubmitted, target),
        move |handle: u64| async move { Ok::<_, String>(records.lock().unwrap()[&handle].clone()) },
    ))
    .await;
    let panic = joined.expect_err("the assert form panics").into_panic();
    let message = panic
        .downcast_ref::<String>()
        .cloned()
        .expect("a formatted panic message");
    assert!(message.contains("ADR-1796"), "{message}");
}

/// Criterion 3: the seed answers tag-db's ids; each new name a fresh UUIDv7.
#[tokio::test]
async fn the_stub_answers_tag_db_seed_ids_and_fresh_uuidv7_for_new_names() {
    let namespace = uuid::Uuid::parse_str(seed::TAG_NAMESPACE).expect("namespace");
    assert_eq!(
        namespace,
        uuid::Uuid::new_v5(
            &uuid::Uuid::NAMESPACE_URL,
            b"https://github.com/yadgarhq/seeds#tag"
        )
    );
    // The four literals of tag-db migration 3 (S3), copied here a second time on
    // purpose: the crate's constant must equal the migration, not itself.
    let migration = [
        (
            "feedback",
            "yadgar:tag:adec7a3d-c61b-5cf3-8740-a5de7d98fcf0",
        ),
        (
            "decision",
            "yadgar:tag:7c290f69-dc22-5287-bd8f-4d4e063672ef",
        ),
        (
            "agent-prompt",
            "yadgar:tag:614266b6-6136-5228-a2d2-4df975738a3e",
        ),
        ("ledger-", "yadgar:tag:de296bea-af88-543f-9c15-63e57e562837"),
    ];
    assert_eq!(seed::RESERVED, migration);
    for (name, id) in migration {
        let v5 = uuid::Uuid::new_v5(&namespace, name.as_bytes());
        assert_eq!(id, format!("yadgar:tag:{v5}"), "{name}");
    }

    let stub = Stub::start().await.expect("the stub starts");
    let mut names: Vec<String> = migration.iter().map(|(n, _)| n.to_string()).collect();
    names.extend(["new-a".to_string(), "new-b".to_string()]);
    let answer = resolve(stub.endpoint(), names, "memory:seed").await;
    assert_eq!(answer.len(), 6);
    for ((name, id), got) in migration.iter().zip(&answer) {
        assert_eq!((got.submitted.as_str(), got.id.as_str()), (*name, *id));
        assert_eq!(got.status, TagStatus::Canonical as i32, "{name}");
    }
    let fresh: Vec<&ResolvedTag> = answer[4..].iter().collect();
    for got in &fresh {
        assert_eq!(got.status, TagStatus::Proposed as i32);
        let uuid = got.id.strip_prefix("yadgar:tag:").expect("a tag URN");
        let uuid = uuid::Uuid::parse_str(uuid).expect("a UUID");
        assert_eq!(uuid.get_version_num(), 7, "{}", got.id);
    }
    assert_ne!(fresh[0].id, fresh[1].id);
    // A name seen before answers its own row again: exact match.
    let again = resolve(stub.endpoint(), vec!["new-a".into()], "memory:again").await;
    assert_eq!(again[0].id, fresh[0].id);
    assert_eq!(stub.calls().len(), 2);
}

/// Criterion 4: a module that never calls ResolveTags fails naming it.
#[tokio::test]
async fn a_module_that_never_calls_resolve_tags_fails_naming_it() {
    let (result, _, _) = run(Defect::NeverResolves).await;
    let failure = result.expect_err("no call must fail");
    assert!(failure.to_string().contains("ResolveTags"), "{failure}");
    assert!(matches!(failure, Failure::NoResolveTags { calls: 0, .. }));
}

/// Criterion 4: calling ResolveTags for some other tag is not calling it for
/// the written one.
#[tokio::test]
async fn a_module_that_resolves_another_tag_fails_naming_resolve_tags() {
    let (result, _, _) = run(Defect::ResolvesAnotherTag).await;
    let failure = result.expect_err("the unknown tag was never resolved");
    assert!(failure.to_string().contains("ResolveTags"), "{failure}");
    assert!(matches!(failure, Failure::NoResolveTags { calls: 1, .. }));
}

/// Criterion 5, ADR-0574: a PROPOSED status the stub never answered (here an
/// id it never minted) is not the status ResolveTags gave.
#[tokio::test]
async fn a_module_that_forges_its_proposed_status_fails() {
    let (result, _, _) = run(Defect::ForgesTheId).await;
    let failure = result.expect_err("a forged id must fail");
    assert!(
        failure.to_string().contains("no PROPOSED status"),
        "{failure}"
    );
    assert!(matches!(failure, Failure::NoProposed { .. }));
}

/// Criterion 5: a module that returns no statuses fails naming PROPOSED.
#[tokio::test]
async fn a_module_that_returns_no_statuses_fails_naming_the_missing_proposed() {
    let (result, _, _) = run(Defect::ReturnsNoStatuses).await;
    let failure = result.expect_err("no status must fail");
    assert!(
        failure.to_string().contains("no PROPOSED status"),
        "{failure}"
    );
    assert!(matches!(failure, Failure::NoProposed { .. }));
}

/// Criterion 6: two runs use two different unknown tags, neither in the seed.
#[tokio::test]
async fn two_runs_use_different_unknown_tags_outside_the_seed() {
    let (first, a, _) = run(Defect::None).await;
    let (second, b, _) = run(Defect::None).await;
    assert_eq!((first, second), (Ok(()), Ok(())));
    assert_ne!(a, b);
    for tag in [&a, &b] {
        assert!(!seed::covers(tag), "{tag} is in the seed");
        assert!(seed::id_of(tag).is_none());
        assert_eq!(
            yadgar_tag::normalise::normalise(tag).as_deref(),
            Ok(tag.as_str())
        );
    }
}

/// Criterion 7: a key without the `memory:` prefix fails naming it.
#[tokio::test]
async fn a_key_without_the_module_prefix_fails_naming_it() {
    let (result, _, _) = run(Defect::UnprefixedKey).await;
    let failure = result.expect_err("an unprefixed key must fail");
    let message = failure.to_string();
    assert!(message.contains("`memory:` prefix"), "{message}");
    assert!(message.contains("\"k1\""), "{message}");
    assert!(matches!(failure, Failure::KeyPrefix { .. }));
}

/// Criterion 7: the prefix with no write key after it is not the write's key.
#[tokio::test]
async fn a_bare_module_prefix_fails() {
    let (result, _, _) = run(Defect::BarePrefix).await;
    let failure = result.expect_err("a bare prefix must fail");
    assert!(
        failure.to_string().contains("`memory:` prefix"),
        "{failure}"
    );
    assert!(matches!(failure, Failure::KeyPrefix { .. }));
}
