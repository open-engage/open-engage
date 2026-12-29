import type { ApiErrorInfo } from '../../lib/api';

export const USER_ID_RE = /^usr_[0-9a-f]{32}$/;
export const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export interface ExportInfo {
    export_id: string;
    status: string;
    download_url?: string | null;
    error?: string | null;
    row_count?: number | null;
    format?: string;
    [key: string]: unknown;
}

export type ExportFormat = 'json' | 'csv';

export interface ExportState {
    userId: string;
    format: ExportFormat;
    exportId: string | null;
    job: ExportInfo | null;
    error: ApiErrorInfo | null;
    busy: boolean;
    polling: boolean;
}

export function initialExportState(userId: string): ExportState {
    return {
        userId,
        format: 'json',
        exportId: null,
        job: null,
        error: null,
        busy: false,
        polling: false,
    };
}

export function resetExportStateForProfile(state: ExportState, userId: string): ExportState {
    return state.userId === userId ? state : initialExportState(userId);
}

export function shouldPollExport(job: ExportInfo | null): boolean {
    return Boolean(job && job.status !== 'completed' && job.status !== 'failed');
}

export function validateMergeTarget(raw: string): ApiErrorInfo | null {
    const target = raw.trim();
    if (!USER_ID_RE.test(target)) {
        return {
            detail: 'target user_id must look like usr_ followed by 32 lowercase hex characters.',
            code: 'invalid_payload',
        };
    }
    return null;
}

export function validateUnmergeId(raw: string): ApiErrorInfo | null {
    const id = raw.trim();
    if (!UUID_RE.test(id)) {
        return {
            detail: 'merge_id must be a uuid (from a merge response or the audit log).',
            code: 'invalid_payload',
        };
    }
    return null;
}

export function parseSuppressExpires(raw: string): { value?: string; error?: ApiErrorInfo } {
    const trimmed = raw.trim();
    if (!trimmed) {
        return {};
    }
    const parsed = new Date(trimmed);
    if (Number.isNaN(parsed.getTime())) {
        return {
            error: { detail: 'expires_at must be a valid date/time.', code: 'invalid_payload' },
        };
    }
    return { value: parsed.toISOString() };
}

export interface ExportResult {
    ok: boolean;
    data?: ExportInfo | null;
    error?: ApiErrorInfo | null;
}

export interface ExportApi {
    create(userId: string, format: ExportFormat): Promise<ExportResult>;
    get(userId: string, exportId: string): Promise<ExportResult>;
}

export interface ExportControllerOptions {
    api: ExportApi;
    onState: (state: ExportState) => void;
    sleep?: (ms: number, signal: AbortSignal) => Promise<void>;
    pollMs?: number;
    maxPolls?: number;
}

function abortableSleep(ms: number, signal: AbortSignal): Promise<void> {
    return new Promise((resolve, reject) => {
        if (signal.aborted) {
            reject(new DOMException('Aborted', 'AbortError'));
            return;
        }
        const timer = setTimeout(() => {
            signal.removeEventListener('abort', onAbort);
            resolve();
        }, ms);
        const onAbort = () => {
            clearTimeout(timer);
            reject(new DOMException('Aborted', 'AbortError'));
        };
        signal.addEventListener('abort', onAbort, { once: true });
    });
}

export class ExportController {
    private state: ExportState;
    private abort: AbortController | null = null;
    private generation = 0;
    private readonly api: ExportApi;
    private readonly onState: (state: ExportState) => void;
    private readonly sleep: (ms: number, signal: AbortSignal) => Promise<void>;
    private readonly pollMs: number;
    private readonly maxPolls: number;

    constructor(userId: string, options: ExportControllerOptions) {
        this.state = initialExportState(userId);
        this.api = options.api;
        this.onState = options.onState;
        this.sleep = options.sleep ?? abortableSleep;
        this.pollMs = options.pollMs ?? 600;
        this.maxPolls = options.maxPolls ?? 40;
    }

    snapshot(): ExportState {
        return { ...this.state };
    }

    setProfile(userId: string): void {
        if (this.state.userId === userId) {
            return;
        }
        this.cancel();
        this.generation += 1;
        this.state = initialExportState(userId);
        this.emit();
    }

    setFormat(format: ExportFormat): void {
        this.state = { ...this.state, format };
        this.emit();
    }

    async create(format: ExportFormat): Promise<void> {
        this.cancel();
        this.generation += 1;
        const generation = this.generation;
        const userId = this.state.userId;
        this.state = {
            ...this.state,
            format,
            exportId: null,
            job: null,
            error: null,
            busy: true,
            polling: false,
        };
        this.emit();
        const created = await this.api.create(userId, format);
        if (generation !== this.generation) {
            return;
        }
        if (!created.ok || !created.data) {
            this.state = { ...this.state, busy: false, error: created.error ?? { status: 0, detail: 'Export failed' } };
            this.emit();
            return;
        }
        this.state = { ...this.state, exportId: created.data.export_id, job: created.data };
        this.emit();
        await this.poll(generation);
    }

    /** Resume polling an accepted export without creating a second request. */
    async resume(): Promise<void> {
        if (this.state.busy || !this.state.exportId || !shouldPollExport(this.state.job)) {
            return;
        }
        this.cancel();
        this.generation += 1;
        await this.poll(this.generation);
    }

    close(): void {
        this.cancel();
        this.generation += 1;
        if (this.state.busy || this.state.polling) {
            this.state = { ...this.state, busy: false, polling: false };
            this.emit();
        }
    }

    dispose(): void {
        this.cancel();
        this.generation += 1;
    }

    private cancel(): void {
        if (this.abort) {
            this.abort.abort();
            this.abort = null;
        }
    }

    private emit(): void {
        this.onState({ ...this.state });
    }

    private async poll(generation: number): Promise<void> {
        const exportId = this.state.exportId;
        if (!exportId) {
            return;
        }
        const userId = this.state.userId;
        const abort = new AbortController();
        this.abort = abort;
        this.state = { ...this.state, busy: true, polling: true, error: null };
        this.emit();
        let job = this.state.job;
        for (let attempt = 0; attempt < this.maxPolls && shouldPollExport(job); attempt += 1) {
            try {
                await this.sleep(this.pollMs, abort.signal);
            } catch {
                return;
            }
            if (abort.signal.aborted || generation !== this.generation) {
                return;
            }
            const polled = await this.api.get(userId, exportId);
            if (abort.signal.aborted || generation !== this.generation) {
                return;
            }
            if (polled.ok && polled.data) {
                job = polled.data;
                this.state = { ...this.state, job };
                this.emit();
            }
        }
        if (abort.signal.aborted || generation !== this.generation) {
            return;
        }
        this.abort = null;
        const error = !job
            ? { status: 0, detail: 'Export failed' }
            : job.status === 'failed'
              ? { status: 0, code: 'export_failed', detail: job.error ?? 'Export generation failed.' }
              : job.status === 'completed'
                ? null
                : {
                      status: 0,
                      code: 'export_not_ready',
                      detail: 'Export is still being generated. Close and reopen to check again shortly.',
                  };
        this.state = { ...this.state, busy: false, polling: false, job, error };
        this.emit();
    }
}

export function createExportController(userId: string, options: ExportControllerOptions): ExportController {
    return new ExportController(userId, options);
}
