//! THE CURATION CALLER (tagapi.proto, ADR-1809, yaadgaar 1108), proved by real
//! handshakes.
//!
//! `PromoteTag`, `AliasTag` and `RetireTag` admit a call only when the verified
//! client leaf's common name is `gateway-caller`, compared exactly. Every other
//! caller is `PERMISSION_DENIED` before `tag-db` is called: another module's
//! leaf, a leaf whose name only looks like the gateway's, and a call with no
//! verified leaf. The reads do not check the caller.
//!
//! **THE REAL LISTENER, NOT A HANDLER CALLED DIRECTLY.** A handler called
//! directly carries no peer certificate, so a test that calls it proves the
//! check and not the wiring that reads the name off the handshake. Each case
//! here serves `TagService` through [`yadgar_tag::serve::builder`] (the function
//! `main` builds its server with), with `clientAuth` `required` or `optional`,
//! in front of the fake `tag-db`, and calls it over mTLS with a leaf minted for
//! the case. The check itself, without a handshake, is in `tests/service.rs`.
//!
//! The listener binds `127.0.0.1` and the client names `localhost` for the
//! server certificate, so the rig never depends on how `localhost` resolves.

mod support;

use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use rcgen::{
    BasicConstraints, CertificateParams, CertifiedIssuer, DnType, ExtendedKeyUsagePurpose, IsCa,
    KeyPair, KeyUsagePurpose,
};
use support::fake_db::{serve as serve_db, tag_at, Script, Seen};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity};
use tonic::{Code, Request, Status};
use yadgar_tag::pb::yadgar::common::v1 as common;
use yadgar_tag::pb::yadgar::tagapi::v1 as api;
use yadgar_tag::pb::yadgar::tagapi::v1::tag_service_client::TagServiceClient;
use yadgar_tag::pb::yadgar::tagapi::v1::tag_service_server::TagServiceServer;
use yadgar_tag::serve::{self, ServerTls};

/// The name on the server certificate, and the name the client verifies.
const SERVED_NAME: &str = "localhost";

/// A certificate authority, the server leaf it issued, and its PEM.
struct Pki {
    ca: CertifiedIssuer<'static, KeyPair>,
    ca_pem: String,
    cert_pem: String,
    key_pem: String,
}

/// A client leaf and its key, both PEM.
struct ClientLeaf {
    cert_pem: String,
    key_pem: String,
}

impl Pki {
    fn new() -> Self {
        let ca_key = KeyPair::generate().unwrap();
        let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        ca_params
            .distinguished_name
            .push(DnType::CommonName, "yadgar-tag curation test authority");
        let ca = CertifiedIssuer::self_signed(ca_params, ca_key).unwrap();

        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(vec![SERVED_NAME.to_string()]).unwrap();
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
        params
            .distinguished_name
            .push(DnType::CommonName, SERVED_NAME);
        let cert = params.signed_by(&key, &ca).unwrap();
        Pki {
            ca_pem: ca.pem(),
            ca,
            cert_pem: cert.pem(),
            key_pem: key.serialize_pem(),
        }
    }

    /// A `clientAuth` leaf this authority issued with common name `cn`, in
    /// the shape `platform` issues: `commonName` and a dNSName SAN equal to
    /// it. Every module's leaf verifies against the one authority, which is
    /// why the name is the check.
    fn client_leaf(&self, cn: &str) -> ClientLeaf {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
        params.distinguished_name.push(DnType::CommonName, cn);
        let cert = params.signed_by(&key, &self.ca).unwrap();
        ClientLeaf {
            cert_pem: cert.pem(),
            key_pem: key.serialize_pem(),
        }
    }
}

/// A PEM written to a file that deletes itself: [`ServerTls`] takes paths.
struct TempPem(PathBuf);

impl TempPem {
    fn with(contents: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "yadgar-tag-curation-{}-{}.pem",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let mut file = std::fs::File::create(&path).unwrap();
        file.write_all(contents.as_bytes()).unwrap();
        TempPem(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempPem {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// The chart's listener defaults, through the seam `main` reads them with.
fn limits() -> serve::ServerLimits {
    let vars = [
        ("LISTEN_MAX_CONCURRENT_STREAMS", "256"),
        ("LISTEN_KEEPALIVE_INTERVAL_SECS", "30"),
        ("LISTEN_KEEPALIVE_TIMEOUT_SECS", "10"),
        ("LISTEN_MAX_HEADER_LIST_BYTES", "16384"),
        ("LISTEN_MAX_CONNECTION_AGE_SECS", "1800"),
    ];
    serve::limits_from_lookup(|key| {
        vars.iter()
            .find(|(k, _)| *k == key)
            .map(|(_, v)| v.to_string())
    })
    .expect("the chart defaults are a valid configuration")
}

/// A verifying [`ServerTls`] with client auth `mode`, built through the same
/// lookup seam `main` reads the environment with.
fn verifying(cert: &Path, key: &Path, ca: &Path, mode: &str) -> ServerTls {
    let vars = [
        ("LISTEN_TLS_ENABLED", "1".to_string()),
        ("LISTEN_TLS_CERT_FILE", cert.display().to_string()),
        ("LISTEN_TLS_KEY_FILE", key.display().to_string()),
        ("LISTEN_TLS_CLIENT_AUTH", mode.to_string()),
        ("LISTEN_TLS_CLIENT_CA_FILE", ca.display().to_string()),
    ];
    serve::from_lookup(|k| {
        vars.iter()
            .find(|(name, _)| *name == k)
            .map(|(_, v)| v.clone())
    })
    .expect("a complete configuration")
    .expect("the flag is set")
}

/// A running `tag` in front of a fake `tag-db`, served over TLS with client
/// auth `mode`.
struct Rig {
    pki: Pki,
    port: u16,
    seen: Arc<Mutex<Seen>>,
    // Held so the files outlive the listener's setup.
    _pems: [TempPem; 3],
}

impl Rig {
    async fn start(mode: &str) -> Self {
        let pki = Pki::new();
        let cert = TempPem::with(&pki.cert_pem);
        let key = TempPem::with(&pki.key_pem);
        let ca = TempPem::with(&pki.ca_pem);
        let tls = verifying(cert.path(), key.path(), ca.path(), mode);

        let (db_port, seen) = serve_db(Script::default()).await;
        let tag = tag_at(db_port).await;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a loopback port");
        let port = listener.local_addr().expect("the bound address").port();
        let mut server = serve::builder(Some(&tls), &limits()).expect("a usable identity");
        let router = server.add_service(TagServiceServer::new(tag));
        tokio::spawn(async move {
            let _ = router
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await;
        });
        Rig {
            pki,
            port,
            seen,
            _pems: [cert, key, ca],
        }
    }

    /// A client presenting a leaf named `cn`, or no leaf.
    async fn client(&self, cn: Option<&str>) -> TagServiceClient<Channel> {
        let mut tls = ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(&self.pki.ca_pem))
            .domain_name(SERVED_NAME);
        if let Some(cn) = cn {
            let leaf = self.pki.client_leaf(cn);
            tls = tls.identity(Identity::from_pem(&leaf.cert_pem, &leaf.key_pem));
        }
        let channel = Endpoint::from_shared(format!("https://127.0.0.1:{}", self.port))
            .unwrap()
            .tls_config(tls)
            .expect("a valid client TLS configuration")
            .connect()
            .await
            .expect("the handshake completes");
        TagServiceClient::new(channel)
    }

    /// How many curation calls reached `tag-db`.
    fn curation_calls(&self) -> usize {
        let seen = self.seen.lock().unwrap();
        seen.promote.len() + seen.alias.len() + seen.retire.len()
    }
}

fn scope() -> Option<common::Scope> {
    Some(common::Scope {
        user_id: "yadgar:user:0193-the-curator".into(),
        request_id: "req-curation".into(),
        ..Default::default()
    })
}

fn key(k: &str) -> Option<common::Idempotency> {
    Some(common::Idempotency { key: k.to_string() })
}

/// The three curation RPCs, each called once through `client`. Each result is
/// named by its RPC so a failure says which one.
async fn curate_all(
    client: &mut TagServiceClient<Channel>,
) -> Vec<(&'static str, Result<(), Status>)> {
    let promote = client
        .promote_tag(Request::new(api::PromoteTagRequest {
            idempotency: key("k-promote"),
            scope: scope(),
            id: "yadgar:tag:p".into(),
            expect_version: 1,
        }))
        .await
        .map(drop);
    let alias = client
        .alias_tag(Request::new(api::AliasTagRequest {
            idempotency: key("k-alias"),
            scope: scope(),
            id: "yadgar:tag:decisions".into(),
            canonical_urn: "yadgar:tag:decision".into(),
            expect_version: 1,
        }))
        .await
        .map(drop);
    let retire = client
        .retire_tag(Request::new(api::RetireTagRequest {
            idempotency: key("k-retire"),
            scope: scope(),
            id: "yadgar:tag:r".into(),
            expect_version: 1,
        }))
        .await
        .map(drop);
    vec![
        ("PromoteTag", promote),
        ("AliasTag", alias),
        ("RetireTag", retire),
    ]
}

/// The gateway's own leaf is admitted on all three, and each call reaches
/// `tag-db`. Without this case the refusals below would pass against a `tag`
/// that refuses everyone.
#[tokio::test]
async fn the_gateway_leaf_curates() {
    let rig = Rig::start("required").await;
    let mut client = rig.client(Some("gateway-caller")).await;

    for (rpc, result) in curate_all(&mut client).await {
        assert!(result.is_ok(), "{rpc} from gateway-caller: {result:?}");
    }
    assert_eq!(rig.curation_calls(), 3, "each admitted call reaches tag-db");
}

/// Another module's leaf verifies against the same authority, and is still
/// refused `PERMISSION_DENIED` on all three, before `tag-db`. These are the
/// callers the NetworkPolicy admits for `ResolveTags`, and one that it does
/// not.
#[tokio::test]
async fn another_module_s_leaf_is_refused_before_tag_db() {
    let rig = Rig::start("required").await;
    for cn in [
        "memory-caller",
        "wiki-caller",
        "seeder-caller",
        "tag-caller",
    ] {
        let mut client = rig.client(Some(cn)).await;
        for (rpc, result) in curate_all(&mut client).await {
            let refused = result.expect_err(&format!("{rpc} from {cn} must be refused"));
            assert_eq!(
                refused.code(),
                Code::PermissionDenied,
                "{rpc} from {cn}: {refused:?}"
            );
            assert!(
                refused.message().contains("gateway-caller"),
                "the refusal names the one caller it admits: {refused:?}"
            );
        }
    }
    assert_eq!(rig.curation_calls(), 0, "no refused call reaches tag-db");
}

/// The name is compared EXACTLY: a trailing space, a case variant and a
/// longer name that starts with the gateway's are all refused.
#[tokio::test]
async fn a_name_that_only_looks_like_the_gateway_s_is_refused() {
    let rig = Rig::start("required").await;
    for cn in [
        "gateway-caller ",
        "Gateway-Caller",
        "gateway-caller-2",
        " gateway-caller",
    ] {
        let mut client = rig.client(Some(cn)).await;
        for (rpc, result) in curate_all(&mut client).await {
            let refused = result.expect_err(&format!("{rpc} from {cn:?} must be refused"));
            assert_eq!(refused.code(), Code::PermissionDenied, "{rpc} from {cn:?}");
        }
    }
    assert_eq!(rig.curation_calls(), 0, "no refused call reaches tag-db");
}

/// A call with no verified leaf has no caller, and is refused. `optional` is
/// the listener mode that lets such a call through the handshake.
#[tokio::test]
async fn a_call_with_no_client_certificate_is_refused_before_tag_db() {
    let rig = Rig::start("optional").await;
    let mut client = rig.client(None).await;

    for (rpc, result) in curate_all(&mut client).await {
        let refused = result.expect_err(&format!("{rpc} with no leaf must be refused"));
        assert_eq!(refused.code(), Code::PermissionDenied, "{rpc}: {refused:?}");
    }
    assert_eq!(rig.curation_calls(), 0, "no refused call reaches tag-db");
}

/// The reads do not check the caller (tagapi.proto): a writer's leaf still
/// lists, and still resolves.
#[tokio::test]
async fn the_reads_do_not_check_the_caller() {
    let rig = Rig::start("required").await;
    let mut client = rig.client(Some("memory-caller")).await;

    client
        .list_tags(Request::new(api::ListTagsRequest {
            scope: scope(),
            ..Default::default()
        }))
        .await
        .expect("ListTags from memory-caller is answered");
    client
        .resolve_tags(Request::new(api::ResolveTagsRequest {
            idempotency: key("memory:k1"),
            scope: scope(),
            tags: vec!["decision".into()],
            reject_unknown: false,
        }))
        .await
        .expect("ResolveTags from memory-caller is answered");

    let seen = rig.seen.lock().unwrap();
    assert_eq!(seen.list.len(), 1);
    assert_eq!(seen.resolve.len(), 1);
}
