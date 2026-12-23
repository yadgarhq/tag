//! `assert_unknown_tag_proposed`: the D51 contract assertion.
//!
//! plans/the-tag-module.md, "The D51 contract test": it "writes a record
//! through the module's own write path with a fresh unknown tag, then asserts
//! that `ResolveTags` received that tag with a key that starts with
//! `<module>:`, that the write's response carries the tag as PROPOSED, and
//! (ADR-1796) that `read_back` returns, for the written record, exactly the tag
//! ids the stub answered and no submitted string".
//!
//! **BOTH THE CALL AND THE STATUS.** A double that answers PROPOSED for any tag
//! would pass a module that never calls `tag`, which is the "test that
//! certifies the defect" class ADR-0574 names. So the recorded call is checked
//! first, and the status the module returns is checked against the answer the
//! stub actually gave.

use std::fmt::Display;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};

use yadgar_tag::pb::yadgar::tag::v1 as db;

use crate::stub::{Call, StartError, Stub};

/// What the module's write function receives.
#[derive(Debug, Clone)]
pub struct Target {
    /// The stub's URI. The module's own `TagService` client dials it.
    pub endpoint: String,
    /// The fresh unknown tag to write the record with.
    pub tag: String,
}

/// One `ResolvedTag` as the module's write response carries it, in a shape
/// that does not depend on whose generated types the module uses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resolved {
    pub submitted: String,
    pub canonical: String,
    /// A `yadgar.tag.v1.TagStatus` value.
    pub status: i32,
    pub id: String,
}

impl Resolved {
    /// From the module's own generated `ResolvedTag`, through the wire: any
    /// prost message with `yadgar.tag.v1.ResolvedTag`'s field numbers decodes.
    pub fn from_message<M: prost::Message>(message: &M) -> Result<Self, prost::DecodeError> {
        let tag: db::ResolvedTag = prost::Message::decode(message.encode_to_vec().as_slice())?;
        Ok(tag.into())
    }
}

impl From<db::ResolvedTag> for Resolved {
    fn from(tag: db::ResolvedTag) -> Self {
        Self {
            submitted: tag.submitted,
            canonical: tag.canonical,
            status: tag.status,
            id: tag.id,
        }
    }
}

/// Why a module failed the contract. The message is the diagnosis.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Failure {
    #[error("the D51 contract stub could not start: {0}")]
    Stub(String),
    #[error("the {module} write with the unknown tag {tag:?} failed: {error}")]
    Write {
        module: String,
        tag: String,
        error: String,
    },
    #[error(
        "D51: the {module} write never called TagService.ResolveTags with the unknown tag \
         {tag:?}; ResolveTags received {calls} call(s), none carrying it"
    )]
    NoResolveTags {
        module: String,
        tag: String,
        calls: usize,
    },
    #[error(
        "ADR-1643: the {module} write called ResolveTags with the key {key:?}, which lacks the \
         `{module}:` prefix or the write key after it; send \"{module}:<the write's own key>\""
    )]
    KeyPrefix { module: String, key: String },
    #[error(
        "D51: the {module} write's response carries no PROPOSED status for the unknown tag \
         {tag:?} with the id {id:?} that ResolveTags answered; it returned {returned:?}"
    )]
    NoProposed {
        module: String,
        tag: String,
        id: String,
        returned: Vec<Resolved>,
    },
    #[error("the {module} read_back of the written record failed: {error}")]
    ReadBack { module: String, error: String },
    #[error(
        "ADR-1796: the {module} record must store exactly the tag ids ResolveTags answered, \
         {expected:?} (the unknown tag's id is {id:?}), and no submitted string; read_back \
         returned {stored:?}"
    )]
    StoredTags {
        module: String,
        id: String,
        expected: Vec<String>,
        stored: Vec<String>,
    },
}

/// A fresh unknown tag per run: `t-<n>-<uuidv7>`, normalised already, never in
/// the seed and never under its `ledger-` prefix. `n` counts runs in this
/// process; the UUIDv7 keeps two processes apart.
pub fn unknown_tag() -> String {
    static RUNS: AtomicU64 = AtomicU64::new(0);
    let n = RUNS.fetch_add(1, Ordering::Relaxed) + 1;
    format!("t-{n}-{}", uuid::Uuid::now_v7().simple())
}

/// The ids a call answered, distinct, in first-occurrence order (what a
/// writer stores, ADR-1796), and the id of `tag` among them.
fn answered_ids(call: &Call, tag: &str) -> (Vec<String>, Option<String>) {
    let tags = call
        .answer
        .as_ref()
        .map(|r| r.tags.as_slice())
        .unwrap_or(&[]);
    let mut ids: Vec<String> = Vec::new();
    for t in tags {
        if !ids.contains(&t.id) {
            ids.push(t.id.clone());
        }
    }
    let id = tags
        .iter()
        .find(|t| t.submitted == tag)
        .map(|t| t.id.clone());
    (ids, id)
}

/// The D51 contract check, returning the failure rather than panicking.
///
/// `write` gets a [`Target`]: it builds the module wired to the stub's endpoint
/// and writes one record through the module's own write path with
/// `target.tag`. It returns the record's handle and the write response's
/// `ResolvedTag` list. `read_back` gets that handle and returns the stored
/// record's tag field, read through the module's own read.
pub async fn check_unknown_tag_proposed<W, WF, K, WE, R, RF, RE>(
    module: &str,
    write: W,
    read_back: R,
) -> Result<(), Failure>
where
    W: FnOnce(Target) -> WF,
    WF: Future<Output = Result<(K, Vec<Resolved>), WE>>,
    WE: Display,
    R: FnOnce(K) -> RF,
    RF: Future<Output = Result<Vec<String>, RE>>,
    RE: Display,
{
    let stub = Stub::start()
        .await
        .map_err(|e: StartError| Failure::Stub(e.to_string()))?;
    let tag = unknown_tag();
    let target = Target {
        endpoint: stub.endpoint(),
        tag: tag.clone(),
    };
    let written = write(target).await.map_err(|e| Failure::Write {
        module: module.to_string(),
        tag: tag.clone(),
        error: e.to_string(),
    })?;
    let (record, returned) = written;

    let calls = stub.calls();
    let call = calls
        .iter()
        .rev()
        .find(|c| c.answer.is_ok() && c.request.tags.contains(&tag))
        .ok_or_else(|| Failure::NoResolveTags {
            module: module.to_string(),
            tag: tag.clone(),
            calls: calls.len(),
        })?;
    let key = call.key();
    let prefix = format!("{module}:");
    if !key.starts_with(&prefix) || key.len() == prefix.len() {
        return Err(Failure::KeyPrefix {
            module: module.to_string(),
            key: key.to_string(),
        });
    }

    let (expected, id) = answered_ids(call, &tag);
    let id = id.unwrap_or_default();
    let proposed = db::TagStatus::Proposed as i32;
    if !returned
        .iter()
        .any(|r| r.submitted == tag && r.status == proposed && r.id == id)
    {
        return Err(Failure::NoProposed {
            module: module.to_string(),
            tag,
            id,
            returned,
        });
    }

    let stored = read_back(record).await.map_err(|e| Failure::ReadBack {
        module: module.to_string(),
        error: e.to_string(),
    })?;
    if stored != expected {
        return Err(Failure::StoredTags {
            module: module.to_string(),
            id,
            expected,
            stored,
        });
    }
    Ok(())
}

/// [`check_unknown_tag_proposed`], panicking with the failure's message. This
/// is the form a module's contract test calls.
pub async fn assert_unknown_tag_proposed<W, WF, K, WE, R, RF, RE>(
    module: &str,
    write: W,
    read_back: R,
) where
    W: FnOnce(Target) -> WF,
    WF: Future<Output = Result<(K, Vec<Resolved>), WE>>,
    WE: Display,
    R: FnOnce(K) -> RF,
    RF: Future<Output = Result<Vec<String>, RE>>,
    RE: Display,
{
    if let Err(failure) = check_unknown_tag_proposed(module, write, read_back).await {
        panic!("{failure}");
    }
}
