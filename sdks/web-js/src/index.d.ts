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

export interface OpenEngageOptions {
  writeKey: string;
  apiHost?: string;
  flushIntervalMs?: number;
  flushAt?: number;
  maxQueueEvents?: number;
  maxQueueBytes?: number;
  persist?: boolean;
  onError?: (problem: Problem, envelope: QueuedEnvelope | null) => void;
  onQueueDrop?: (envelope: QueuedEnvelope) => void;
}

export interface CallOptions {
  messageId?: string;
  timestamp?: string;
  context?: Record<string, unknown>;
  integrations?: Record<string, unknown>;
}

export type QueuedAck =
  | { queued: true; messageId: string }
  | { queued: false; reason: string };

export interface ConsentGrant {
  channel: "email" | "sms" | "webhook";
  purpose: string;
  status: "granted" | "denied" | "revoked";
}

export interface ConsentInput {
  grants: ConsentGrant[];
}

export interface ConsentResult {
  queued: boolean;
  reason?: string;
}

export interface FlushResult {
  sent: number;
  duplicates: number;
  rejected: number;
  errors: BatchErrorEntry[];
}

export interface OpenEngageClient {
  readonly droppedCount: number;
  identify(userId: string, traits?: Record<string, unknown>, options?: CallOptions): Promise<QueuedAck>;
  track(event: string, properties?: Record<string, unknown>, options?: CallOptions): Promise<QueuedAck>;
  page(name?: string, properties?: Record<string, unknown>, options?: CallOptions): Promise<QueuedAck>;
  screen(name?: string, properties?: Record<string, unknown>, options?: CallOptions): Promise<QueuedAck>;
  group(groupId: string, traits?: Record<string, unknown>, options?: CallOptions): Promise<QueuedAck>;
  alias(previousId: string, newId: string, options?: CallOptions): Promise<QueuedAck>;
  consent(input: ConsentInput): Promise<ConsentResult>;
  reset(): Promise<void>;
  flush(): Promise<FlushResult>;
}

export declare function createClient(options: OpenEngageOptions, env?: unknown): OpenEngageClient;
export declare function init(options: OpenEngageOptions): OpenEngageClient;
export declare function identify(userId: string, traits?: Record<string, unknown>, options?: CallOptions): Promise<QueuedAck>;
export declare function track(event: string, properties?: Record<string, unknown>, options?: CallOptions): Promise<QueuedAck>;
export declare function page(name?: string, properties?: Record<string, unknown>, options?: CallOptions): Promise<QueuedAck>;
export declare function screen(name?: string, properties?: Record<string, unknown>, options?: CallOptions): Promise<QueuedAck>;
export declare function group(groupId: string, traits?: Record<string, unknown>, options?: CallOptions): Promise<QueuedAck>;
export declare function alias(previousId: string, newId: string, options?: CallOptions): Promise<QueuedAck>;
export declare function consent(input: ConsentInput): Promise<ConsentResult>;
export declare function reset(): Promise<void>;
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
  reset: typeof reset;
  flush: typeof flush;
  VERSION: string;
};
export default openengage;
