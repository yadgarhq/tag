//! #1169: the stub seeds ALIAS rows, so a reader's test can show an alias
//! followed to its target (ADR-1796: a record keeps the id it was written with,
//! a reader follows `canonical_urn`).

mod support;

use support::{client, resolve};
use yadgar_tag_contract::pb::yadgar::tag::v1::TagStatus;
use yadgar_tag_contract::pb::yadgar::tagapi::v1::BatchGetTagsRequest;
use yadgar_tag_contract::{seed, AliasError, Stub};

async fn batch_get(
    stub: &Stub,
    ids: &[&str],
) -> yadgar_tag_contract::pb::yadgar::tagapi::v1::BatchGetTagsResponse {
    let request = BatchGetTagsRequest {
        ids: ids.iter().map(|s| s.to_string()).collect(),
        ..Default::default()
    };
    client(stub.endpoint())
        .await
        .batch_get_tags(request)
        .await
        .expect("BatchGetTags")
        .into_inner()
}

/// ResolveTags on an alias name follows it: the target's id and name, the
/// substitution flagged, and the alias row's own id different from the target's.
#[tokio::test]
async fn resolve_follows_an_alias_to_its_target() {
    let stub = Stub::start().await.expect("the stub starts");
    let target = seed::id_of("decision").expect("seeded");
    let alias_id = stub.alias("decisions", "decision").expect("seeded alias");
    assert_ne!(alias_id, target);
    assert!(alias_id.starts_with("yadgar:tag:"));

    let got = resolve(stub.endpoint(), vec!["Decisions".into()], "memory:a", false)
        .await
        .expect("ResolveTags");
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].submitted, "Decisions");
    assert_eq!(got[0].canonical, "decision");
    assert_eq!(got[0].id, target);
    assert!(got[0].substituted);
    assert_eq!(got[0].status, TagStatus::Canonical as i32);
}

/// A read-only resolve knows the alias: it is not refused as unknown.
#[tokio::test]
async fn a_read_only_resolve_knows_the_alias() {
    let stub = Stub::start().await.expect("the stub starts");
    stub.alias("decisions", "decision").expect("seeded alias");
    let got = resolve(stub.endpoint(), vec!["decisions".into()], "", true)
        .await
        .expect("ResolveTags");
    assert_eq!(got[0].id, seed::id_of("decision").expect("seeded"));
}

/// BatchGetTags on the alias id answers the ALIAS row with `canonical_urn`,
/// then the target row it was not asked for (tagapi: one hop).
#[tokio::test]
async fn batch_get_of_an_alias_appends_its_target() {
    let stub = Stub::start().await.expect("the stub starts");
    let target = seed::id_of("decision").expect("seeded");
    let alias_id = stub.alias("decisions", "decision").expect("seeded alias");
    let answer = batch_get(&stub, &[&alias_id]).await;
    let rows: Vec<(String, String, i32, String)> = answer
        .tags
        .iter()
        .map(|t| {
            let id = t.meta.as_ref().expect("meta").id.clone();
            (id, t.name.clone(), t.status, t.canonical_urn.clone())
        })
        .collect();
    assert_eq!(
        rows,
        vec![
            (
                alias_id.clone(),
                "decisions".into(),
                TagStatus::Alias as i32,
                target.into()
            ),
            (
                target.into(),
                "decision".into(),
                TagStatus::Canonical as i32,
                String::new()
            ),
        ]
    );
    assert!(answer.unknown_ids.is_empty());
}

/// A target that was requested too is answered once, in request order.
#[tokio::test]
async fn batch_get_does_not_repeat_a_requested_target() {
    let stub = Stub::start().await.expect("the stub starts");
    let target = seed::id_of("decision").expect("seeded");
    let alias_id = stub.alias("decisions", "decision").expect("seeded alias");
    let answer = batch_get(&stub, &[target, &alias_id]).await;
    let ids: Vec<String> = answer
        .tags
        .iter()
        .map(|t| t.meta.as_ref().expect("meta").id.clone())
        .collect();
    assert_eq!(ids, vec![target.to_string(), alias_id]);
}

/// Several aliases of one target each get their own id and the target once.
#[tokio::test]
async fn two_aliases_of_one_target_share_it() {
    let stub = Stub::start().await.expect("the stub starts");
    let a = stub.alias("decisions", "decision").expect("alias");
    let b = stub.alias("dec", "decision").expect("alias");
    assert_ne!(a, b);
    let answer = batch_get(&stub, &[&a, &b]).await;
    assert_eq!(answer.tags.len(), 3);
}

/// What the stub refuses to seed: tag-db's own rules for an alias row.
#[tokio::test]
async fn the_stub_refuses_an_alias_tag_db_would_refuse() {
    let stub = Stub::start().await.expect("the stub starts");
    assert_eq!(
        stub.alias("x", "nowhere").unwrap_err(),
        AliasError::UnknownTarget("nowhere".into())
    );
    // A PROPOSED row is not a CANONICAL target.
    resolve(stub.endpoint(), vec!["fresh".into()], "memory:k", false)
        .await
        .expect("ResolveTags");
    assert_eq!(
        stub.alias("x", "fresh").unwrap_err(),
        AliasError::TargetNotCanonical("fresh".into())
    );
    // A name a row already holds, reserved or proposed.
    assert_eq!(
        stub.alias("feedback", "decision").unwrap_err(),
        AliasError::NameTaken("feedback".into())
    );
    assert_eq!(
        stub.alias("fresh", "decision").unwrap_err(),
        AliasError::NameTaken("fresh".into())
    );
    // An alias never points at an alias.
    stub.alias("decisions", "decision").expect("alias");
    assert_eq!(
        stub.alias("dec", "decisions").unwrap_err(),
        AliasError::TargetNotCanonical("decisions".into())
    );
    // The name tag would look up: tag normalises before it forwards.
    assert_eq!(
        stub.alias("Upper", "decision").unwrap_err(),
        AliasError::NotNormalised("Upper".into())
    );
    assert_eq!(
        stub.alias("decision", "decision").unwrap_err(),
        AliasError::NameTaken("decision".into())
    );
}
