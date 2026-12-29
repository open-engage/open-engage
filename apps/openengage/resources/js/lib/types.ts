// Wire shapes copied verbatim from 01-api-contracts; field names are never
// renamed by the frontend. Index signatures keep unknown fields tolerated.

export interface PageList<T> {
    data: T[];
    next_cursor: string | null;
}

export interface SessionInfo {
    user_id: string | null;
    email: string | null;
    display_name?: string | null;
    role: string | null;
    scopes: string[];
    csrf: string | null;
    can_unmask: boolean;
    [key: string]: unknown;
}

export interface ErrorInfo {
    status?: number;
    code?: string;
    detail?: string;
    title?: string;
    request_id?: string;
    [key: string]: unknown;
}

export type JsonObject = Record<string, unknown>;

export interface Segment {
    segment_id: string;
    name: string;
    description?: string | null;
    kind: string;
    rule?: unknown;
    rule_version: number;
    mode: string;
    freshness_slo?: string | null;
    status: string;
    member_count: number;
    member_count_exact?: boolean;
    member_count_computed_at?: string | null;
    evaluated_at?: string | null;
    reconciled_at?: string | null;
    membership_origin?: string | null;
    membership_status?: string | null;
    captured_at?: string | null;
    capture_error?: string | null;
    membership_error?: string | null;
    snapshot_of?: string | null;
    snapshot_rule_version?: number | null;
    created_at?: string | null;
    updated_at?: string | null;
    last_run?: JsonObject | null;
    [key: string]: unknown;
}

export interface MemberRow {
    segment_id?: string;
    user_id: string;
    rule_version?: number;
    source?: string;
    matched_at?: string | null;
    evaluated_at?: string | null;
    attributes?: unknown;
    [key: string]: unknown;
}

export interface Journey {
    journey_id: string;
    name: string;
    description?: string | null;
    status: string;
    version: number;
    active_version?: number | null;
    reentry_policy?: string | null;
    trigger?: unknown;
    entry_conditions?: unknown;
    exit_conditions?: unknown;
    goals?: unknown;
    entry_node_id?: string | null;
    nodes?: unknown;
    edges?: unknown;
    created_at?: string | null;
    updated_at?: string | null;
    [key: string]: unknown;
}

export interface JourneyRun {
    run_id: string;
    journey_id: string;
    journey_version: number;
    user_id: string;
    entry_epoch?: number | null;
    status: string;
    current_node_id?: string | null;
    context?: unknown;
    started_at?: string | null;
    ended_at?: string | null;
    end_reason?: string | null;
    updated_at?: string | null;
    waiting_on?: JsonObject | null;
    goal_name?: string | null;
    [key: string]: unknown;
}

export interface Identifier {
    type: string;
    value: string;
    created_at?: string | null;
    [key: string]: unknown;
}

export interface Profile {
    user_id: string;
    anonymous_id?: string | null;
    identifiers: Identifier[];
    attributes?: unknown;
    status: string;
    merged_into?: string | null;
    erased_at?: string | null;
    first_seen_at?: string | null;
    last_seen_at?: string | null;
    created_at?: string | null;
    updated_at?: string | null;
    event_count?: number;
    suppressed?: boolean;
    suppression_reasons?: string[];
    pii_unmasked?: boolean;
    [key: string]: unknown;
}

export interface ProfileDirectoryRow {
    user_id: string;
    status: string;
    attributes?: JsonObject | null;
    tags?: string[];
    contacts?: { email?: string | null; phone?: string | null } | null;
    segment_names?: string[];
    last_event?: { type?: string | null; occurred_at?: string | null } | null;
    merged_into?: string | null;
    erased_at?: string | null;
    first_seen_at?: string | null;
    last_seen_at?: string | null;
    event_count?: number;
    identifier_types?: string[];
    consents?: Record<string, unknown>;
    [key: string]: unknown;
}

export interface ProfileEvent {
    event_id: string;
    user_id?: string;
    type: string;
    occurred_at?: string | null;
    received_at?: string | null;
    properties?: unknown;
    message_id?: string | null;
    anonymous_id?: string | null;
    source?: string | null;
    [key: string]: unknown;
}

export interface Consent {
    consent_id: string;
    user_id?: string;
    channel: string;
    purpose: string;
    status: string;
    source?: string | null;
    occurred_at?: string | null;
    recorded_at?: string | null;
    [key: string]: unknown;
}

export interface TemplateRecord {
    template_id: string;
    name: string;
    channel: string;
    version: number;
    status: string;
    subject?: string | null;
    body: string;
    from_email?: string | null;
    from_name?: string | null;
    reply_to?: string | null;
    created_at?: string | null;
    updated_at?: string | null;
    [key: string]: unknown;
}

export interface SendRecord {
    message_id: string;
    user_id?: string | null;
    channel: string;
    origin?: string | null;
    idempotency_key?: string | null;
    journey_id?: string | null;
    run_id?: string | null;
    node_id?: string | null;
    journey_version?: number | null;
    recipient_hash?: string | null;
    provider?: string | null;
    provider_message_id?: string | null;
    status: string;
    status_reason?: string | null;
    attempts?: number;
    scheduled_at?: string | null;
    sent_at?: string | null;
    accepted_at?: string | null;
    delivered_at?: string | null;
    bounced_at?: string | null;
    failed_at?: string | null;
    created_at?: string | null;
    updated_at?: string | null;
    metadata?: unknown;
    [key: string]: unknown;
}

export interface Destination {
    destination_id: string;
    name: string;
    type?: string;
    status: string;
    endpoint_url: string;
    event_types?: string[];
    concurrency_limit?: number;
    timeout_ms?: number;
    max_attempts?: number;
    signing_secret_prefix?: string | null;
    last_tested_at?: string | null;
    last_test_status?: string | null;
    created_at?: string | null;
    updated_at?: string | null;
    [key: string]: unknown;
}

export interface RequestPreview {
    available?: boolean;
    fields?: unknown;
    omitted_keys?: number;
    note?: string;
    [key: string]: unknown;
}

export interface ResponsePreview {
    status_code?: number | null;
    error?: string | null;
    body_captured?: boolean;
    headers?: Record<string, string> | null;
    body?: string | null;
    truncated?: boolean;
    note?: string;
    [key: string]: unknown;
}

export interface OutboundDelivery {
    source: string;
    record_id: string;
    webhook_event_id?: string | null;
    delivery_id?: string | null;
    message_id?: string | null;
    destination_id?: string | null;
    destination_name?: string | null;
    channel?: string;
    endpoint?: string | null;
    endpoint_url?: string | null;
    max_attempts?: number | null;
    replayable?: boolean;
    discardable?: boolean;
    retryable?: boolean;
    retry_class?: string;
    event_type: string;
    subject_id?: string | null;
    status: string;
    attempts?: number;
    response_code?: number | null;
    due_at?: string | null;
    last_status_code?: number | null;
    last_error?: string | null;
    delivered_at?: string | null;
    dead_lettered_at?: string | null;
    replay_of?: string | null;
    created_at?: string | null;
    updated_at?: string | null;
    request_preview?: RequestPreview | null;
    response?: ResponsePreview | null;
    disposition?: { reason?: string; actor?: string; created_at?: string | null } | null;
    [key: string]: unknown;
}

export interface ErasureStep {
    step_name: string;
    step_order?: number;
    status: string;
    attempts?: number;
    error?: string | null;
    [key: string]: unknown;
}

export interface Erasure {
    request_id: string;
    user_id: string;
    related_user_ids?: string[];
    status: string;
    reason?: string | null;
    requested_at?: string | null;
    completed_at?: string | null;
    key_destroyed_at?: string | null;
    canary_result?: unknown;
    error?: string | null;
    steps?: ErasureStep[];
    [key: string]: unknown;
}

export interface ImportFile {
    file_index?: number;
    file_name?: string;
    size_bytes?: number;
    sha256?: string;
    rows_read?: number;
    state?: string;
    [key: string]: unknown;
}

export interface ImportJob {
    import_id: string;
    state: string;
    dry_run?: boolean;
    dry_run_id?: string | null;
    dry_run_passed?: boolean | null;
    source_type?: string | null;
    provider?: string | null;
    backfill?: boolean;
    suppress_triggers?: boolean;
    file_count?: number;
    rows_read?: number;
    rows_ok?: number;
    rows_skipped?: number;
    rows_errored?: number;
    events_filtered?: number;
    profiles_created?: number;
    profiles_matched?: number;
    profiles_merged?: number;
    profiles_quarantined?: number;
    events_ingested?: number;
    events_duplicate?: number;
    bytes_processed?: number;
    percent_complete?: number;
    error_summary?: { total?: number; by_code?: JsonObject } | null;
    parity_status?: string | null;
    warnings?: unknown;
    last_error?: unknown;
    files?: ImportFile[];
    created_at?: string | null;
    started_at?: string | null;
    completed_at?: string | null;
    updated_at?: string | null;
    [key: string]: unknown;
}

export interface ImportErrorRow {
    error_id: string;
    file_name?: string | null;
    row_number?: number | null;
    external_id?: string | null;
    error_code?: string | null;
    field?: string | null;
    message?: string | null;
    raw_row?: string | null;
    raw_row_truncated?: boolean;
    dry_run?: boolean;
    created_at?: string | null;
    [key: string]: unknown;
}

export interface UsageCounter {
    counter_key: string;
    bucket_kind: string;
    bucket_start?: string | null;
    used: number;
    [key: string]: unknown;
}

export interface Usage {
    counters: UsageCounter[];
    profiles_total: number;
    events_total: number;
    [key: string]: unknown;
}

export interface TeamMember {
    user_id: string;
    email: string;
    display_name?: string | null;
    status: string;
    role?: string | null;
    mfa?: { totp_enabled?: boolean; webauthn_count?: number; method?: string; last_verified_at?: string | null } | null;
    last_login_at?: string | null;
    created_at?: string | null;
    [key: string]: unknown;
}

export interface ApiKeyRecord {
    api_key_id: string;
    name: string;
    key_prefix: string;
    scopes: string[];
    status: string;
    effective_status?: string | null;
    created_by?: string | null;
    created_by_email?: string | null;
    created_by_display_name?: string | null;
    created_by_role?: string | null;
    created_at?: string | null;
    last_used_at?: string | null;
    revoked_at?: string | null;
    expires_at?: string | null;
    [key: string]: unknown;
}

export interface ApiKeyPolicy {
    default_ttl_days: number;
    max_ttl_days: number;
    default_grace_hours: number;
    max_grace_hours: number;
}

export interface CreatedApiKeyResult {
    api_key_id: string;
    name: string;
    key_prefix: string;
    api_key: string;
    scopes: string[];
    expires_at: string;
    created_by?: string | null;
    created_by_email?: string | null;
    rotated_from?: string;
    old_expires_at?: string | null;
    [key: string]: unknown;
}

export interface AuditVerifyResult {
    ok: boolean;
    checked: number;
    first_invalid?: {
        seq: number;
        entry_id: string;
        reason: string;
    } | null;
}

export interface AuditRow {
    entry_id: string;
    seq: number;
    event_type: string;
    actor_type?: string | null;
    actor_id?: string | null;
    subject_type?: string | null;
    subject_id?: string | null;
    payload?: unknown;
    prev_hash?: string | null;
    entry_hash?: string | null;
    created_at?: string | null;
    [key: string]: unknown;
}
