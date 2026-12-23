//! tag S7 and ADR-1804: the stub itself. Its seed, its `BatchGetTags`, its
//! call log of every RPC, and its fault hook.

mod support;

use support::{client, resolve};
use tonic::Code;
use yadgar_tag_contract::pb::yadgar::tag::v1::{ResolvedTag, TagStatus};
use yadgar_tag_contract::pb::yadgar::tagapi::v1::BatchGetTagsRequest;
use yadgar_tag_contract::{seed, Call, Rpc, Stub, Times};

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
    let answer = resolve(stub.endpoint(), names, "memory:seed", false)
        .await
        .expect("ResolveTags");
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
    let again = resolve(stub.endpoint(), vec!["new-a".into()], "memory:again", false)
        .await
        .expect("ResolveTags");
    assert_eq!(again[0].id, fresh[0].id);
    assert_eq!(stub.calls().len(), 2);
}

/// The `BatchGetTags` answer for `ids`, through the stub.
async fn batch_get(
    stub: &Stub,
    ids: &[&str],
) -> Result<yadgar_tag_contract::pb::yadgar::tagapi::v1::BatchGetTagsResponse, tonic::Status> {
    let request = BatchGetTagsRequest {
        ids: ids.iter().map(|s| s.to_string()).collect(),
        ..Default::default()
    };
    Ok(client(stub.endpoint())
        .await
        .batch_get_tags(request)
        .await?
        .into_inner())
}

/// ADR-1804: BatchGetTags answers the stub's rows, in request order and once
/// per id, with name and status; an id no row has is listed, not refused.
#[tokio::test]
async fn batch_get_tags_answers_the_rows_the_stub_holds() {
    let stub = Stub::start().await.expect("the stub starts");
    let fresh = resolve(
        stub.endpoint(),
        vec!["new-thing".into()],
        "memory:k1",
        false,
    )
    .await
    .expect("ResolveTags")[0]
        .id
        .clone();
    let decision = seed::id_of("decision").expect("seeded");
    let nowhere = "yadgar:tag:0192f3c1-8a4e-7c2d-9b11-5f0e7a3d84c6";
    let answer = batch_get(&stub, &[&fresh, decision, nowhere, &fresh])
        .await
        .expect("BatchGetTags");
    let rows: Vec<(String, String, i32, bool)> = answer
        .tags
        .iter()
        .map(|t| {
            let id = t.meta.as_ref().expect("meta").id.clone();
            (id, t.name.clone(), t.status, t.is_reserved)
        })
        .collect();
    assert_eq!(
        rows,
        vec![
            (
                fresh.clone(),
                "new-thing".into(),
                TagStatus::Proposed as i32,
                false
            ),
            (
                decision.into(),
                "decision".into(),
                TagStatus::Canonical as i32,
                true
            ),
        ]
    );
    assert_eq!(answer.unknown_ids, vec![nowhere.to_string()]);
    let ledger = batch_get(&stub, &[seed::id_of("ledger-").expect("seeded")])
        .await
        .expect("BatchGetTags");
    assert!(ledger.tags[0].is_prefix);
}

/// ADR-1804: BatchGetTags refuses what tag/v1 refuses: no id, or an id that is
/// not a `yadgar:tag:` URN, with INVALID_ARGUMENT.
#[tokio::test]
async fn batch_get_tags_refuses_ids_tag_v1_refuses() {
    let stub = Stub::start().await.expect("the stub starts");
    for ids in [&[][..], &["memory:not-a-tag"][..]] {
        let refused = batch_get(&stub, ids).await.expect_err("refused");
        assert_eq!(refused.code(), Code::InvalidArgument, "{ids:?}");
    }
}

/// ADR-1804: the log keeps every RPC with its request; a stub nobody called
/// logs nothing.
#[tokio::test]
async fn the_log_keeps_every_rpc_with_its_request() {
    let stub = Stub::start().await.expect("the stub starts");
    assert!(stub.calls().is_empty());
    let ids = [
        seed::id_of("decision").expect("seeded"),
        seed::id_of("feedback").expect("seeded"),
    ];
    batch_get(&stub, &ids).await.expect("BatchGetTags");
    let _ = client(stub.endpoint())
        .await
        .list_tags(yadgar_tag_contract::pb::yadgar::tagapi::v1::ListTagsRequest::default())
        .await;
    let rpcs: Vec<Rpc> = stub.calls().iter().map(Call::rpc).collect();
    assert_eq!(rpcs, vec![Rpc::BatchGetTags, Rpc::ListTags]);
    let batches = stub.batch_get_calls();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].request.ids, ids.map(String::from).to_vec());
    assert!(stub.resolve_calls().is_empty());
    assert_eq!(
        stub.calls()[1].refusal().map(|r| r.0),
        Some(Code::Unimplemented)
    );
}

/// The four codes memory M5 needs (ADR-1804).
const FAULTS: [Code; 4] = [
    Code::Unavailable,
    Code::DeadlineExceeded,
    Code::Internal,
    Code::InvalidArgument,
];

/// ADR-1804: a `Next` fault answers its status once, is logged with it, and
/// the call after it is answered normally.
#[tokio::test]
async fn a_next_fault_answers_its_status_once() {
    let stub = Stub::start().await.expect("the stub starts");
    let decision = seed::id_of("decision").expect("seeded");
    for code in FAULTS {
        stub.fail(Rpc::ResolveTags, code, "tag \"a b\"", Times::Next);
        let refused = resolve(stub.endpoint(), vec!["x".into()], "memory:k1", false)
            .await
            .expect_err("faulted");
        assert_eq!((refused.code(), refused.message()), (code, "tag \"a b\""));
        let healed = resolve(stub.endpoint(), vec!["decision".into()], "memory:k2", false)
            .await
            .expect("the next call is answered");
        assert_eq!(healed[0].id, decision);

        stub.fail(Rpc::BatchGetTags, code, "down", Times::Next);
        assert_eq!(
            batch_get(&stub, &[decision])
                .await
                .expect_err("faulted")
                .code(),
            code
        );
        batch_get(&stub, &[decision])
            .await
            .expect("the next call is answered");
    }
    let refusals: Vec<Option<Code>> = stub
        .calls()
        .iter()
        .map(|c| c.refusal().map(|r| r.0))
        .collect();
    let expected: Vec<Option<Code>> = FAULTS
        .iter()
        .flat_map(|c| [Some(*c), None, Some(*c), None])
        .collect();
    assert_eq!(refusals, expected);
}

/// ADR-1804: an `Always` fault answers every call until `heal`, and only on
/// its own RPC.
#[tokio::test]
async fn an_always_fault_holds_until_healed() {
    let stub = Stub::start().await.expect("the stub starts");
    let decision = seed::id_of("decision").expect("seeded");
    for code in FAULTS {
        stub.fail(Rpc::BatchGetTags, code, "down", Times::Always);
        for _ in 0..3 {
            let refused = batch_get(&stub, &[decision]).await.expect_err("faulted");
            assert_eq!((refused.code(), refused.message()), (code, "down"));
        }
        let resolved: Vec<ResolvedTag> =
            resolve(stub.endpoint(), vec!["decision".into()], "memory:k", false)
                .await
                .expect("another RPC is not faulted");
        assert_eq!(resolved[0].id, decision);
        stub.heal(Rpc::BatchGetTags);
        batch_get(&stub, &[decision]).await.expect("healed");
    }
}
