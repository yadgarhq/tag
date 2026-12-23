//! `tag` — the tag module's logic service.
//!
//! **It holds no store, and that absence is the design (D4).** There is no sqlx
//! and no `yadgar-store` in this crate's dependency tree: a logic service reaches
//! its data only over the `-db` API, which is what makes the twin a connection
//! concentrator rather than merely a boundary. N replicas of this service with
//! embedded pools would multiply connections against an engine with hard limits.
//!
//! What `tag` adds in front of `tag-db` is normalisation (`normalise`) and the
//! request checks the plan gives the logic tier. Every other answer, and every
//! refusal `tag-db` makes, reaches the caller unchanged (`service`).

#![forbid(unsafe_code)]

pub mod cache;
pub mod normalise;
pub mod rotate;
pub mod serve;
pub mod service;
pub mod upstream;

/// Generated from the vendored contract (D16, D70). The module tree mirrors the
/// protobuf package path — generated cross-package references are emitted as
/// `super::super::common::v1::Meta`, so a flattened tree fails to compile.
pub mod pb {
    pub mod yadgar {
        pub mod common {
            pub mod v1 {
                tonic::include_proto!("yadgar.common.v1");
            }
        }
        pub mod tag {
            /// **THE LINT IS ALLOWED FOR THE GENERATED FILE AND FOR NOTHING
            /// ELSE**, as `yadgarhq/gateway` allows it for `project.v1`. The
            /// contract documents its rules with bulleted lists whose items
            /// wrap, and `prost` re-emits each comment line with a single
            /// leading space, which `clippy::doc_lazy_continuation` reads as an
            /// unindented continuation. `disable_comments` would drop the
            /// contract's prose from the generated types. The attribute sits on
            /// a module that holds only the `include_proto!`.
            #[allow(clippy::doc_lazy_continuation)]
            pub mod v1 {
                tonic::include_proto!("yadgar.tag.v1");
            }
        }
        pub mod tagapi {
            /// The same allow, for the same reason, as `tag::v1` above.
            #[allow(clippy::doc_lazy_continuation)]
            pub mod v1 {
                tonic::include_proto!("yadgar.tagapi.v1");
            }
        }
    }
}
