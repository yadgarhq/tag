//! The reserved seed the stub answers, with tag-db's own ids.
//!
//! plans/the-tag-module.md, "The D51 contract test": the stub "answers the
//! reserved seed with the same UUIDv5 ids as tag-db's seed migration (S7 copies
//! the four ids from S3's migration as literals and tests them against the
//! namespace and names), so a module's criteria can name those ids".
//!
//! COPIED, NOT IMPORTED. `yadgar-tag-db` is a store crate, and a logic-tier
//! repository carries no store crate in its dependency tree (D4). The literals
//! below are those of tag-db migration 3 (`src/schema.rs`, tag-db v0.1, S3) and
//! `tag-db/src/seed.rs`; `tests/contract_helper.rs` recomputes each one.

/// The fixed UUIDv5 namespace of tag ids (D35, D86): UUIDv5 over the URL
/// namespace and `https://github.com/yadgarhq/seeds#tag`.
pub const TAG_NAMESPACE: &str = "b44b684a-2033-586b-b0e5-62eafc4a04a9";

/// The reserved seed set (ADR-1624) and each tag's id,
/// `yadgar:tag:<uuidv5(TAG_NAMESPACE, name)>`. `ledger-` is a prefix row.
pub const RESERVED: [(&str, &str); 4] = [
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

/// The seeded id of a reserved name, or `None` for any other name.
pub fn id_of(name: &str) -> Option<&'static str> {
    RESERVED.iter().find(|(n, _)| *n == name).map(|(_, id)| *id)
}

/// Whether a name is in the seed: a reserved name, or a name under a reserved
/// prefix (`ledger-698` falls under `ledger-`).
pub fn covers(name: &str) -> bool {
    RESERVED
        .iter()
        .any(|(n, _)| *n == name || (n.ends_with('-') && name.starts_with(n)))
}
