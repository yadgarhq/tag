//! `yadgar-tag-contract` — the D51 contract-test helper (tag S7).
//!
//! D51: every module that tags a record calls `tag` on its write path, and a
//! module without the contract test does not ship. This crate is that test's
//! shared half. A tagging module takes it as a git dev-dependency, pinned at a
//! tag of `yadgarhq/tag` (ADR-0526), and runs one assertion against its own
//! write and read path:
//!
//! ```text
//! yadgar_tag_contract::assert_unknown_tag_proposed(
//!     "memory",
//!     |target| async move {
//!         // Build memory wired to `target.endpoint`, write one record with
//!         // `target.tag` under the key "memory:<k>", and return the record's
//!         // handle and the response's ResolvedTag list as `Resolved`s.
//!     },
//!     |record| async move {
//!         // Read the record back through memory's own read; return its
//!         // stored tag ids.
//!     },
//! )
//! .await;
//! ```
//!
//! What it holds (plans/the-tag-module.md, "The D51 contract test"):
//!
//! - [`Stub`]: an in-process `TagService` running the real logic tier
//!   (`yadgar_tag::service::Tag`, its normalisation included) over a small
//!   in-memory store that does exact match or propose, recording each call. The
//!   reserved seed answers with tag-db's own UUIDv5 ids ([`seed`]); each new
//!   PROPOSED name gets a fresh `yadgar:tag:<uuidv7>`.
//! - [`assert_unknown_tag_proposed`] and its non-panicking form
//!   [`check_unknown_tag_proposed`].

#![forbid(unsafe_code)]

mod check;
pub mod seed;
mod store;
mod stub;

pub use check::{
    assert_unknown_tag_proposed, check_unknown_tag_proposed, unknown_tag, Failure, Resolved, Target,
};
pub use stub::{AliasError, Call, Exchange, Logged, Rpc, StartError, Stub, Times};
/// The generated `yadgar.tag.v1` and `yadgar.tagapi.v1` types this crate
/// speaks, for a test that wants a client of the stub without its own.
pub use yadgar_tag::pb;
