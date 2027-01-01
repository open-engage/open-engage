/** @openengage/web-js types — mirrors docs/specs/05 §2.10 (web-js surface). */

export interface ProblemErrorEntry {
  field: string;
  code: string;
  message: string;
}

export interface Problem {
  type: string;
  title: string;
  status: number;
  detail: string;
  instance: string;
  code: string;
  request_id: string;
  errors: ProblemErrorEntry[];
}

export interface BatchErrorEntry {
  index: number;
  messageId?: string;
  field?: string;
  code: string;
  message: string;
}

export interface QueuedEnvelope {
  type: "identify" | "track" | "page" | "screen" | "group" | "alias";
  messageId: string;
  timestamp: string;
  userId?: string;
  anonymousId?: string;
  event?: string;
  name?: string;
  groupId?: string;
  previousId?: string;
  traits?: Record<string, unknown>;
  properties?: Record<string, unknown>;
  context?: Record<string, unknown>;
  integrations?: Record<string, unknown>;
  [key: string]: unknown;
}

export interface StorageState {
  backend: "indexeddb" | "localstorage" | "memory" | "none";
  available: boolean;
  reason: string | null;
  lastError?: string | null;
}

export type QueueFullPolicy = "drop-oldest" | "reject";

export interface OpenEngageOptions {
  /** API key with ingest:write. Only a one-way fingerprint is used for 401/403 auth pause. */
  writeKey: string;
  apiHost?: string;
  flushIntervalMs?: number;
  flushAt?: number;
  maxQueueEvents?: number;
  maxQueueBytes?: number;
  queueFullPolicy?: QueueFullPolicy;
  persist?: boolean;
  /** Local expiry for never-attempted records. Default 30 days. */
  unattemptedTtlMs?: number;
  /** Ambiguous send retry budget. Default 24h. */
  retryBudgetMs?: number;
  /** Safety margin subtracted from the ambiguous retry budget. Default 5m. */
  retrySafetyMarginMs?: number;
  /** Multi-tab batch lease duration. Default 30s. */
  leaseMs?: number;
  /** Storage namespace; also required to scope legacy v1 migration. */
  sourceNamespace?: string;
  /** Explicit legacy v1 migration mapping. Off by default. */
  migrateLegacy?: boolean | string;
  onError?: (problem: Problem, envelope: QueuedEnvelope | null) => void;
  onQueueDrop?: (envelope: QueuedEnvelope) => void;
}

export interface CallOptions {
  messageId?: string;
  timestamp?: string;
  context?: Record<string, unknown>;
  integrations?: Record<string, unknown>;
  purpose?: string;
  channel?: string;
}

export type QueuedAck =
  | { queued: true; messageId: string; durable?: false }
  | { queued: false; reason: string; messageId?: string };

export interface ConsentGrant {
  channel: string;
  purpose: string;
  status: "granted" | "denied" | "revoked" | (string & {});
}

export interface ConsentInput {
  grants: ConsentGrant[];
}

export type ConsentResult =
  | { queued: true; local: true; serverSync: "requires_backend" }
  | { queued: false; local?: boolean; reason: string; serverSync: "requires_backend" };

export interface RegisterDeviceInput {
  userId?: string;
  token: string;
  platform?: "ios" | "android" | "web" | "unknown";
  provider?: "apns" | "fcm" | "web_push" | null;
  locale?: string | null;
}

export interface EngagementInput {
  eventType: "delivered" | "opened" | "clicked" | "tapped" | "converted";
  userId?: string;
  messageId?: string | null;
  channel?: string;
  occurredAt?: string | null;
  dedupeKey?: string | null;
  metadata?: Record<string, unknown>;
}

export interface UnsupportedResult {
  queued: false;
  ok: false;
  reason: string;
  requires_backend: true;
}

export interface FlushResult {
  sent: number;
  duplicates: number;
  rejected: number;
  blocked: number;
  /** Rows still queued within the flush snapshot, including rows paused by 401/403. */
  deferred: number;
  ambiguous: number;
  errors: BatchErrorEntry[];
}

export interface ReceiptResultStatus {
  status: "accepted" | "duplicate" | "rejected";
  code: string | null;
  messageId: string;
}

export type ReceiptValidationResult =
  | { ok: false }
  | {
      ok: true;
      v2: boolean;
      statuses?: ReceiptResultStatus[];
      errors: BatchErrorEntry[];
      errorGroups: Map<number, BatchErrorEntry[]>;
    };

export interface ForgetLocalResult {
  cleared: boolean;
  reason?: string;
}

export interface OpenEngageClient {
  readonly droppedCount: number;
  readonly storageState: StorageState;
  identify(userId: string, traits?: Record<string, unknown>, options?: CallOptions): Promise<QueuedAck>;
  track(event: string, properties?: Record<string, unknown>, options?: CallOptions): Promise<QueuedAck>;
  page(name?: string, properties?: Record<string, unknown>, options?: CallOptions): Promise<QueuedAck>;
  screen(name?: string, properties?: Record<string, unknown>, options?: CallOptions): Promise<QueuedAck>;
  group(groupId: string, traits?: Record<string, unknown>, options?: CallOptions): Promise<QueuedAck>;
  alias(previousId: string, newId: string, options?: CallOptions): Promise<QueuedAck>;
  consent(input: ConsentInput): Promise<ConsentResult>;
  registerDevice(input: RegisterDeviceInput): Promise<UnsupportedResult>;
  unregisterDevice(input: { userId?: string; token: string }): Promise<UnsupportedResult>;
  deleteDevice(deviceId: string, userId?: string): Promise<UnsupportedResult>;
  listInAppMessages(userId?: string, limit?: number): Promise<UnsupportedResult>;
  markInAppRead(messageId: string, userId?: string, status?: string): Promise<UnsupportedResult>;
  trackEngagement(input: EngagementInput): Promise<UnsupportedResult>;
  engagementSummary(days?: number): Promise<UnsupportedResult>;
  reset(): Promise<void>;
  forgetLocal(): Promise<ForgetLocalResult>;
  shutdown(deadlineMs?: number): Promise<void>;
  flush(): Promise<FlushResult>;
}

export declare const VERSION: string;
export declare function backoffDelayMs(attempt: number, jitterMs?: number): number;
export declare function parseRetryAfterSeconds(value: string | number | null | undefined, nowMs?: number): number;
export declare function validateReceipt202(
  body: unknown,
  batchEnvelopes: Array<Pick<QueuedEnvelope, "messageId">>,
): ReceiptValidationResult;

export declare function createClient(options: OpenEngageOptions, env?: unknown): OpenEngageClient;
export declare function init(options: OpenEngageOptions): OpenEngageClient;
export declare function identify(userId: string, traits?: Record<string, unknown>, options?: CallOptions): Promise<QueuedAck>;
export declare function track(event: string, properties?: Record<string, unknown>, options?: CallOptions): Promise<QueuedAck>;
export declare function page(name?: string, properties?: Record<string, unknown>, options?: CallOptions): Promise<QueuedAck>;
export declare function screen(name?: string, properties?: Record<string, unknown>, options?: CallOptions): Promise<QueuedAck>;
export declare function group(groupId: string, traits?: Record<string, unknown>, options?: CallOptions): Promise<QueuedAck>;
export declare function alias(previousId: string, newId: string, options?: CallOptions): Promise<QueuedAck>;
export declare function consent(input: ConsentInput): Promise<ConsentResult>;
export declare function registerDevice(input: RegisterDeviceInput): Promise<UnsupportedResult>;
export declare function unregisterDevice(input: { userId?: string; token: string }): Promise<UnsupportedResult>;
export declare function deleteDevice(deviceId: string, userId?: string): Promise<UnsupportedResult>;
export declare function listInAppMessages(userId?: string, limit?: number): Promise<UnsupportedResult>;
export declare function markInAppRead(messageId: string, userId?: string, status?: string): Promise<UnsupportedResult>;
export declare function trackEngagement(input: EngagementInput): Promise<UnsupportedResult>;
export declare function engagementSummary(days?: number): Promise<UnsupportedResult>;
export declare function reset(): Promise<void>;
export declare function forgetLocal(): Promise<ForgetLocalResult>;
export declare function shutdown(deadlineMs?: number): Promise<void>;
export declare function flush(): Promise<FlushResult>;

declare const openengage: {
  init: typeof init;
  createClient: typeof createClient;
  identify: typeof identify;
  track: typeof track;
  page: typeof page;
  screen: typeof screen;
  group: typeof group;
  alias: typeof alias;
  consent: typeof consent;
  registerDevice: typeof registerDevice;
  unregisterDevice: typeof unregisterDevice;
  deleteDevice: typeof deleteDevice;
  listInAppMessages: typeof listInAppMessages;
  markInAppRead: typeof markInAppRead;
  trackEngagement: typeof trackEngagement;
  engagementSummary: typeof engagementSummary;
  reset: typeof reset;
  forgetLocal: typeof forgetLocal;
  shutdown: typeof shutdown;
  flush: typeof flush;
  VERSION: string;
};
export default openengage;
