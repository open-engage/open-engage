//! HTTP request tracing: W3C trace context propagation, request ids, the
//! `http.server` span, and bounded HTTP error metrics.
//!
//! No OTLP exporter is required; spans flow through the host's `tracing`
//! subscriber and export is a no-op unless the host attaches one.

use std::time::Instant;

use laravel::http::{Middleware, Next, Request, Response};
use tracing::Instrument;

use crate::observability::{request_id_or_mint, route_class, TraceContext};

pub struct TraceMiddleware;

impl Middleware for TraceMiddleware {
    async fn handle(&self, mut request: Request, next: Next) -> laravel::Result<Response> {
        let path = request.path().to_string();
        if path == "/healthz" || path == "/up" {
            return Ok(next.run(request).await);
        }
        let route = route_class(&path);
        let method = request.method().as_str().to_string();
        let traceparent = request.header("traceparent").map(str::to_owned);
        let tracestate = request.header("tracestate").map(str::to_owned);
        let request_id = request_id_or_mint(request.header("x-request-id"));
        let context = TraceContext::from_headers(traceparent.as_deref(), tracestate.as_deref());
        let trace_id = context.trace_id_hex();
        let span_id = context.span_id_hex();
        let traceparent_out = context.to_traceparent();
        request.extensions_mut().insert(context);

        let started = Instant::now();
        let span = tracing::info_span!(
            "http.server",
            trace_id = %trace_id,
            span_id = %span_id,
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
        Ok(response
            .with_header("traceparent", traceparent_out)
            .with_header("x-request-id", request_id))
    }
}
