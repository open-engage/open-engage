//! HTTP request tracing: W3C trace context propagation, request ids, the
//! `http.server` span, and bounded HTTP error metrics.
//!
//! No OTLP exporter is required; spans flow through the host's `tracing`
//! subscriber and export is a no-op unless the host attaches one.

use std::time::Instant;

use laravel::http::{Middleware, Next, Request, Response};
use tracing::Instrument;

use crate::observability::{RequestContext, TraceContext, request_id_or_mint, route_class};

pub struct TraceMiddleware;

impl Middleware for TraceMiddleware {
    async fn handle(&self, mut request: Request, next: Next) -> laravel::Result<Response> {
        let path = request.path().to_string();
        if path == "/healthz" || path == "/up" {
            return Ok(next.run(request).await);
        }
        let route = route_class(&path);
        let method = request.method().as_str().to_string();
        // Laravel created and attached the canonical ID before global
        // middleware runs. Reuse it so framework request spans/logs, this
        // middleware, handlers and the response all agree. The fallback is
        // only for requests constructed outside the application kernel.
        let request_id = request
            .id()
            .map(str::to_owned)
            .unwrap_or_else(|| request_id_or_mint(request.header("x-request-id")));
        // Public API clients are untrusted: do not let them choose trace IDs,
        // sampling flags or tracestate. The composition root disables Laravel's
        // inbound continuation. When tracing is active, use the framework's
        // locally created request span; otherwise mint a local W3C root.
        let (traceparent_out, tracestate_out) =
            open_engage_engine::delivery::current_trace_context().unwrap_or_else(|| {
                let root = TraceContext::mint();
                (root.to_traceparent(), root.tracestate().map(str::to_owned))
            });
        let context = TraceContext::from_headers(Some(&traceparent_out), tracestate_out.as_deref());
        let trace_id = context.trace_id_hex();
        let request_context = RequestContext::new(
            request_id.clone(),
            traceparent_out.clone(),
            tracestate_out.clone(),
        );
        request.extensions_mut().insert(request_context);

        let started = Instant::now();
        let span = tracing::info_span!(
            "http.server",
            trace_id = %trace_id,
            request_id = %request_id,
            method = %method,
            route_class = route,
            status = tracing::field::Empty,
            duration_ms = tracing::field::Empty,
        );
        let response = next.run(request).instrument(span.clone()).await;
        let status = response.status().as_u16();
        let duration_ms = started.elapsed().as_millis() as u64;
        span.record("status", status);
        span.record("duration_ms", duration_ms);
        if status >= 400 {
            crate::metrics::record_http_error(route, status);
        }
        tracing::info!(
            parent: &span,
            trace_id = %trace_id,
            request_id = %request_id,
            method = %method,
            route_class = route,
            status,
            duration_ms,
            "request completed"
        );
        let response = response
            .with_header("traceparent", traceparent_out)
            .with_header("x-request-id", request_id);
        Ok(match tracestate_out {
            Some(tracestate) => response.with_header("tracestate", tracestate),
            None => response,
        })
    }
}
