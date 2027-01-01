//! The caller's deadline bounds the `tag-db` hop (ADR-1019; plans/the-tag-module.md
//! S6).
//!
//! S6: given an incoming `ResolveTags` with `grpc-timeout` 2 seconds and a
//! `tag-db` that never answers, when `tag` calls `tag-db`, then that call
//! carries a `grpc-timeout` of at most 2 seconds (derived with `Deadline::of`),
//! and the caller gets `DEADLINE_EXCEEDED` within 3 seconds.
//!
//! The caller reaches `tag` over a real loopback connection, so the
//! `grpc-timeout` header is set by tonic's client and read by `tag`'s handler,
//! exactly as in production. The ceiling is the chart's 14 s, well above 2 s,
//! so a bound of at most 2 s proves the caller's deadline was used, not the
//! ceiling.

mod support;

use std::time::{Duration, Instant};

use support::fake_db::{wire, Script};
use tonic::{Code, Request};
use yadgar_tag::pb::yadgar::common::v1 as common;
use yadgar_tag::pb::yadgar::tagapi::v1 as api;
use yadgar_tag::pb::yadgar::tagapi::v1::tag_service_client::TagServiceClient;
use yadgar_tag::pb::yadgar::tagapi::v1::tag_service_server::TagServiceServer;

/// Serve `tag`, wired to a `tag-db` that never answers, and dial it.
async fn tag_over_a_silent_store() -> (
    TagServiceClient<tonic::transport::Channel>,
    std::sync::Arc<std::sync::Mutex<support::fake_db::Seen>>,
) {
    let (tag, seen) = wire(Script {
        hang: true,
        ..Default::default()
    })
    .await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a loopback port");
    let addr = listener.local_addr().expect("the bound address");
    tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(TagServiceServer::new(tag))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
            .await;
    });
    let client = TagServiceClient::connect(format!("http://{addr}"))
        .await
        .expect("tag accepted the connection");
    (client, seen)
}

#[tokio::test]
async fn the_caller_s_deadline_bounds_the_tag_db_call() {
    let (mut client, seen) = tag_over_a_silent_store().await;

    let mut request = Request::new(api::ResolveTagsRequest {
        idempotency: Some(common::Idempotency {
            key: "memory:k1".into(),
        }),
        scope: None,
        tags: vec!["decision".into()],
        reject_unknown: false,
    });
    request.set_timeout(Duration::from_secs(2));

    let started = Instant::now();
    let refused = tokio::time::timeout(Duration::from_secs(10), client.resolve_tags(request))
        .await
        .expect("the call must end; the test's own bound is 10 s")
        .expect_err("tag-db never answers");
    let took = started.elapsed();

    assert_eq!(refused.code(), Code::DeadlineExceeded, "{refused:?}");
    assert!(
        took < Duration::from_secs(3),
        "the caller must get its answer within 3 s, took {took:?}"
    );

    let seen = seen.lock().unwrap();
    assert_eq!(seen.timeouts.len(), 1, "tag-db is called once");
    let inner = seen.timeouts[0].expect("the tag-db call carries a grpc-timeout");
    assert!(
        inner <= Duration::from_secs(2),
        "the tag-db call's grpc-timeout must be at most 2 s, was {inner:?}"
    );
}

/// With no deadline from the caller, the tag-db call still carries one: the
/// ceiling (`tagDb.requestTimeoutSeconds`, 14 s here).
#[tokio::test]
async fn without_a_caller_deadline_the_ceiling_bounds_the_call() {
    let (tag, seen) = wire(Script::default()).await;
    use yadgar_tag::pb::yadgar::tagapi::v1::tag_service_server::TagService;

    tag.list_tags(Request::new(api::ListTagsRequest::default()))
        .await
        .expect("listed");

    let inner = seen.lock().unwrap().timeouts[0].expect("a grpc-timeout");
    assert!(
        inner <= Duration::from_secs(14) && inner > Duration::from_secs(13),
        "the ceiling must bound the call, was {inner:?}"
    );
}

// ---------------------------------------------------------------------------
// Whose bound cut the call: the caller's deadline, or tag's own ceiling.
// ---------------------------------------------------------------------------

use std::sync::{Arc, Mutex};
use support::fake_db::wire_with_ceiling;
use yadgar_tag::pb::yadgar::tagapi::v1::tag_service_server::TagService;

/// Captures what the handlers log, for one test thread.
#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Logs {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Logs {
    type Writer = Logs;
    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

impl Logs {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
    }
}

/// Collect this thread's `tracing` output for as long as the guard lives.
///
/// Thread-local, so the tests in this binary can run in parallel.
fn capturing() -> (tracing::subscriber::DefaultGuard, Logs) {
    // A SECOND, PROCESS-WIDE DISPATCHER, kept alive so `tracing-core` never has
    // exactly one. With one it asks only the thread that first hits a callsite,
    // and a bare test thread caches "never" for a callsite another test's live
    // capture needs (yadgar 610, iam-db#233). Registered BEFORE the scoped one,
    // so any live capture implies it. Losing the race to a global someone else
    // set is as good: it is registered too.
    static BASELINE: std::sync::Once = std::sync::Once::new();
    BASELINE.call_once(|| {
        let _ = tracing::subscriber::set_global_default(
            tracing_subscriber::fmt()
                .with_writer(std::io::sink)
                .finish(),
        );
    });
    let logs = Logs::default();
    let guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_writer(logs.clone())
            .with_ansi(false)
            .finish(),
    );
    (guard, logs)
}

/// An event whose callsite a thread with NO subscriber registers first.
fn probe_event() {
    tracing::info!("a probe whose callsite a bare thread registers first");
}

/// Pins `capturing`. `tracing-core` caches a callsite's interest at its first
/// hit, and with exactly one dispatcher alive it asks only the hitting thread's
/// own default. A test thread with no capture that hits a callsite first caches
/// "never" for the process, and a capture another test thread has live sees no
/// line. The assertion in `a_call_cut_by_the_ceiling_is_deadline_exceeded` is
/// negative, so that miss would pass it silently. Deterministic: the bare thread
/// is joined before the capturing thread emits. It fails only when it runs with
/// no other capture live; `--exact` runs it alone.
#[test]
fn capturing_sees_an_event_whose_callsite_a_bare_thread_registers_first() {
    let (_guard, logs) = capturing();
    std::thread::spawn(probe_event).join().expect("bare thread");
    probe_event();
    assert_eq!(
        logs.text().matches("a probe whose callsite").count(),
        1,
        "the capture must see the event: {:?}",
        logs.text()
    );
}

fn a_list(timeout: Option<Duration>) -> Request<api::ListTagsRequest> {
    let mut request = Request::new(api::ListTagsRequest::default());
    if let Some(timeout) = timeout {
        request.set_timeout(timeout);
    }
    request
}

/// A silent `tag-db` cut by tag's own ceiling is `DEADLINE_EXCEEDED`, as memory
/// and wiki answer (ADR-1919 (1)): the service ran out of its own time, which
/// is not the same cause as a store that cannot be reached. Both shapes: no
/// caller deadline, and a caller deadline above the ceiling. Neither logs "tag-db returned an error": tag-db returned
/// nothing.
#[tokio::test]
async fn a_call_cut_by_the_ceiling_is_deadline_exceeded() {
    let (_guard, logs) = capturing();
    let ceiling = Duration::from_millis(300);
    let (tag, _) = wire_with_ceiling(
        Script {
            hang: true,
            ..Default::default()
        },
        ceiling,
    )
    .await;

    for timeout in [None, Some(Duration::from_secs(5))] {
        let started = Instant::now();
        let refused = tag
            .list_tags(a_list(timeout))
            .await
            .expect_err("tag-db never answers");
        assert_eq!(
            refused.code(),
            Code::DeadlineExceeded,
            "{timeout:?}: {refused:?}"
        );
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "{timeout:?}: the ceiling must cut the call, took {:?}",
            started.elapsed()
        );
    }
    assert!(
        !logs.text().contains("tag-db returned an error"),
        "tag's own cut is not a tag-db error:\n{}",
        logs.text()
    );
}

/// A caller deadline below the ceiling stays `DEADLINE_EXCEEDED`: the caller's
/// own time ran out, so there is nothing to retry against.
#[tokio::test]
async fn a_call_cut_by_the_caller_s_deadline_stays_deadline_exceeded() {
    let (tag, _) = wire(Script {
        hang: true,
        ..Default::default()
    })
    .await;

    let refused = tag
        .list_tags(a_list(Some(Duration::from_millis(300))))
        .await
        .expect_err("tag-db never answers");
    assert_eq!(refused.code(), Code::DeadlineExceeded, "{refused:?}");
}

/// A `DEADLINE_EXCEEDED` that tag-db itself ANSWERED, well inside every bound,
/// is tag-db's refusal and passes through unchanged.
#[tokio::test]
async fn a_deadline_exceeded_answered_by_tag_db_passes_through() {
    let (tag, _) = wire(Script {
        list: Some(Err((
            Code::DeadlineExceeded,
            "the pool acquire ran past the request deadline".into(),
        ))),
        ..Default::default()
    })
    .await;

    let refused = tag
        .list_tags(a_list(None))
        .await
        .expect_err("tag-db refused");
    assert_eq!(refused.code(), Code::DeadlineExceeded);
    assert_eq!(
        refused.message(),
        "the pool acquire ran past the request deadline"
    );
}
