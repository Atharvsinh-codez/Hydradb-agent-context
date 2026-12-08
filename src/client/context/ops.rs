use std::sync::OnceLock;
use std::time::Instant;

use axum::extract::{MatchedPath, Request};
use axum::http::{Method, StatusCode};
use axum::response::Response;
use prometheus::core::Collector;
use prometheus::{HistogramOpts, HistogramVec, IntCounterVec, IntGauge, Opts, TextEncoder};

static METRICS: OnceLock<Metrics> = OnceLock::new();

struct Metrics {
    requests: IntCounterVec,
    latency: HistogramVec,
    in_flight: IntGauge,
    freshness: IntCounterVec,
}

pub(super) fn initialize() {
    METRICS.get_or_init(|| Metrics {
        requests: IntCounterVec::new(
            Opts::new("graph_context_requests_total", "Agent context HTTP outcomes"),
            &["operation", "outcome"],
        )
        .expect("valid context counter"),
        latency: HistogramVec::new(
            HistogramOpts::new("graph_context_request_seconds", "Agent context HTTP latency")
                .buckets(vec![0.005, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0]),
            &["operation"],
        )
        .expect("valid context histogram"),
        in_flight: IntGauge::new("graph_context_in_flight", "Admitted context requests").expect("valid context gauge"),
        freshness: IntCounterVec::new(
            Opts::new(
                "graph_context_freshness_events_total",
                "Context freshness and restore fencing events",
            ),
            &["event"],
        )
        .expect("valid context freshness counter"),
    });
}

pub(super) fn append(out: &mut String) {
    let Some(metrics) = METRICS.get() else { return };
    let mut families = metrics.requests.collect();
    families.extend(metrics.latency.collect());
    families.extend(metrics.in_flight.collect());
    families.extend(metrics.freshness.collect());
    families.retain(|family| !family.get_metric().is_empty());
    let mut context = String::new();
    if TextEncoder::new().encode_utf8(&families, &mut context).is_ok() {
        out.push_str(&context);
    } else {
        tracing::warn!("context metrics could not be encoded");
    }
}

pub(super) enum Freshness {
    GuardUnavailable,
    SnapshotMismatch,
    IntentRecovered,
    ReadRetry,
}

pub(super) fn freshness(event: Freshness) {
    let label = match event {
        Freshness::GuardUnavailable => "guard_unavailable",
        Freshness::SnapshotMismatch => "snapshot_mismatch",
        Freshness::IntentRecovered => "intent_recovered",
        Freshness::ReadRetry => "read_retry",
    };
    if let Some(metrics) = METRICS.get() {
        metrics.freshness.with_label_values(&[label]).inc();
    }
}

#[derive(Clone)]
pub(super) struct ErrorCode(pub(super) &'static str);

pub(super) struct InFlight;

impl InFlight {
    pub(super) fn enter() -> Self {
        if let Some(metrics) = METRICS.get() {
            metrics.in_flight.inc();
        }
        Self
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        if let Some(metrics) = METRICS.get() {
            metrics.in_flight.dec();
        }
    }
}

pub(super) struct RequestSample {
    op: &'static str,
    started: Instant,
}

impl RequestSample {
    pub(super) fn start(request: &Request) -> Self {
        let path = request.extensions().get::<MatchedPath>().map(MatchedPath::as_str);
        let op = match (request.method(), path) {
            (&Method::POST, Some("/v1/memories:recall")) => "memory_recall",
            (&Method::GET, Some("/v1/memories")) => "memory_list",
            (&Method::PUT, Some("/v1/memories/{key}")) => "memory_write",
            (&Method::DELETE, Some("/v1/memories" | "/v1/memories/{key}")) => "memory_delete",
            (_, Some("/v1/context/export")) => "data_export",
            (_, Some("/v1/knowledge/search")) => "knowledge_search",
            (_, Some("/v1/knowledge/publish")) => "knowledge_publish",
            (&Method::DELETE, Some("/v1/knowledge/sources/{version}/{source}")) => "knowledge_delete",
            (&Method::GET, Some("/v1/knowledge/jobs/{id}")) => "job_status",
            (_, Some("/v1/knowledge/ingest" | "/v1/knowledge/jobs/{id}" | "/v1/knowledge/jobs/{id}/run")) => "knowledge_ingest",
            _ => "other",
        };
        Self {
            op,
            started: Instant::now(),
        }
    }

    pub(super) fn finish(self, response: &Response) {
        let Some(metrics) = METRICS.get() else { return };
        let code = response.extensions().get::<ErrorCode>().map(|e| e.0);
        let outcome = match code {
            Some("context_busy") => "busy",
            Some("context_project_paused") => "paused",
            Some("preview_freshness_unavailable" | "visibility_changed_retry") => "stale",
            Some("embedding_provider_unavailable" | "embedding_adapter_disabled") => "provider",
            Some(
                "candidate_limit"
                | "scan_limit"
                | "response_bytes_limit"
                | "top_k_limit"
                | "chunk_count_limit"
                | "preview_active_chunk_limit"
                | "memory_slot_limit"
                | "preview_job_limit"
                | "embedding_project_budget"
                | "job_attempt_limit"
                | "source_reader_limit"
                | "text_bytes_limit"
                | "memory_page_limit",
            ) => "limit",
            _ => match response.status() {
                status if status.is_success() => "ok",
                StatusCode::UNAUTHORIZED => "unauthorized",
                StatusCode::FORBIDDEN => "forbidden",
                StatusCode::NOT_FOUND => "not_found",
                StatusCode::CONFLICT => "conflict",
                StatusCode::PAYLOAD_TOO_LARGE => "limit",
                StatusCode::GATEWAY_TIMEOUT => "timeout",
                StatusCode::SERVICE_UNAVAILABLE => "unavailable",
                status if status.is_client_error() => "invalid",
                _ => "error",
            },
        };
        metrics.requests.with_label_values(&[self.op, outcome]).inc();
        metrics
            .latency
            .with_label_values(&[self.op])
            .observe(self.started.elapsed().as_secs_f64());
    }
}
