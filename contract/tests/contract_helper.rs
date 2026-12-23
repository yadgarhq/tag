//! tag S7: the D51 contract-test helper (plans/the-tag-module.md, "S7").
//!
//! Each test plays a tagging module: a write function that dials the stub with
//! its own `TagService` client and keeps its records in a map, and a
//! `read_back` that reads the stored tag field. The variants are the defects
//! the helper exists to catch.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

mod support;
use support::resolve;

use yadgar_tag_contract::pb::yadgar::tag::v1::TagStatus;
use yadgar_tag_contract::{
    assert_unknown_tag_proposed, check_unknown_tag_proposed, seed, Failure, Resolved, Target,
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
    /// Sends no key on a writing call; tag refuses it and the write fails.
    Keyless,
    /// Sends a read-only check (reject_unknown); tag refuses the unknown tag,
    /// and the write swallows the refusal and stores nothing.
    ReadOnly,
    /// Resolves (writing), then runs a keyless read-only check of the same
    /// tag. Correct: the writing call is the one the helper must judge.
    ResolvesThenChecks,
    /// Resolves, then stores no tag at all.
    StoresNothing,
    /// Stores the ids and the submitted strings beside them.
    StoresIdsAndSubmitted,
}

/// A module's write path: resolve (unless the defect skips it), store, answer.
async fn write(
    records: Records,
    defect: Defect,
    target: Target,
) -> Result<(u64, Vec<Resolved>), String> {
    let submitted = vec![target.tag.clone()];
    let (endpoint, tags) = (target.endpoint.clone(), submitted.clone());
    let resolved = match defect {
        Defect::NeverResolves => Ok(Vec::new()),
        Defect::UnprefixedKey => resolve(endpoint, tags, "k1", false).await,
        Defect::BarePrefix => resolve(endpoint, tags, "memory:", false).await,
        Defect::ResolvesAnotherTag => {
            resolve(endpoint, vec!["another".into()], "memory:k1", false).await
        }
        Defect::Keyless => resolve(endpoint, tags, "", false).await,
        Defect::ReadOnly => Ok(resolve(endpoint, tags, "memory:k1", true)
            .await
            .unwrap_or_default()),
        Defect::ResolvesThenChecks => {
            let written = resolve(endpoint.clone(), tags.clone(), "memory:k1", false).await;
            resolve(endpoint, tags, "", true)
                .await
                .map_err(|e| e.to_string())?;
            written
        }
        _ => resolve(endpoint, tags, "memory:k1", false).await,
    };
    let resolved = resolved.map_err(|status| status.to_string())?;
    let ids = resolved.iter().map(|t| t.id.clone());
    let stored = match defect {
        Defect::StoresSubmitted | Defect::NeverResolves => submitted,
        Defect::StoresNothing => Vec::new(),
        Defect::StoresIdsAndSubmitted => ids.chain(submitted).collect(),
        _ => ids.collect(),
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
            let returned = out.as_ref().map(|(_, r)| r.clone()).unwrap_or_default();
            *w_seen.lock().unwrap() = Some((tag, returned));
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

/// ADR-1804: a call that carried the tag but that tag refused (a keyless
/// writing call) is reported with the refusal, not as "never called".
#[tokio::test]
async fn a_keyless_write_fails_showing_the_refusal() {
    let (result, tag, _) = run(Defect::Keyless).await;
    let failure = result.expect_err("a keyless write must fail");
    let message = failure.to_string();
    assert!(message.contains("InvalidArgument"), "{message}");
    assert!(message.contains("idempotency key"), "{message}");
    assert!(message.contains(&tag), "{message}");
    assert!(matches!(failure, Failure::Refused { .. }), "{failure:?}");
}

/// ADR-1804: a read-only check (reject_unknown) of the unknown tag is refused
/// by tag; a write that swallows the refusal is still reported with it.
#[tokio::test]
async fn a_read_only_check_fails_showing_the_refusal() {
    let (result, _, _) = run(Defect::ReadOnly).await;
    let failure = result.expect_err("a read-only check must fail");
    let message = failure.to_string();
    assert!(message.contains("reject_unknown"), "{message}");
    assert!(message.contains("InvalidArgument"), "{message}");
    assert!(matches!(failure, Failure::Refused { .. }), "{failure:?}");
}

/// ADR-1804: only a writing call (reject_unknown = false) answers the
/// contract; a later read-only check of the same tag is not the call judged.
#[tokio::test]
async fn a_read_only_check_after_the_writing_call_is_not_the_call_judged() {
    let (result, _, _) = run(Defect::ResolvesThenChecks).await;
    assert_eq!(result, Ok(()));
}

/// ADR-1804: a record that stores no tag fails on its stored tags.
#[tokio::test]
async fn a_module_that_stores_nothing_fails_on_the_stored_tags() {
    let (result, _, _) = run(Defect::StoresNothing).await;
    let failure = result.expect_err("storing nothing must fail");
    assert!(failure.to_string().contains("ADR-1796"), "{failure}");
    assert!(matches!(failure, Failure::StoredTags { ref stored, .. } if stored.is_empty()));
}

/// ADR-1804: ids beside the submitted strings are not exactly the ids.
#[tokio::test]
async fn a_module_that_stores_ids_and_submitted_strings_fails_on_the_stored_tags() {
    let (result, tag, _) = run(Defect::StoresIdsAndSubmitted).await;
    let failure = result.expect_err("a submitted string beside the ids must fail");
    assert!(failure.to_string().contains("ADR-1796"), "{failure}");
    assert!(
        matches!(failure, Failure::StoredTags { ref stored, .. } if stored.len() == 2 && stored[1] == tag)
    );
}
