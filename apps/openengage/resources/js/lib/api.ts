import { toast } from './toast';

import type { ErrorInfo } from './types';

export interface FieldProblem {
    field?: string;
    code?: string;
    message?: string;
    [key: string]: unknown;
}

export interface ApiErrorInfo extends ErrorInfo {
    errors?: FieldProblem[];
}

export interface ApiResult<T = unknown> {
    ok: boolean;
    status: number;
    data: T | null;
    error: ApiErrorInfo | null;
}

export interface RequestOptions {
    csrf?: string | null;
    /** Suppress the global error toast (the caller renders the problem inline). */
    quiet?: boolean;
    headers?: Record<string, string>;
}

/** Append defined, non-empty query params to a path. */
export function buildQuery(
    path: string,
    params: Record<string, string | number | boolean | null | undefined>,
): string {
    const entries = Object.entries(params)
        .filter(([, value]) => value !== null && value !== undefined && value !== '')
        .map(([key, value]) => `${encodeURIComponent(key)}=${encodeURIComponent(String(value))}`);
    if (entries.length === 0) {
        return path;
    }
    return `${path}${path.includes('?') ? '&' : '?'}${entries.join('&')}`;
}

function toError(status: number, data: unknown): ApiErrorInfo {
    const obj = (data !== null && typeof data === 'object' ? data : {}) as Record<string, unknown>;
    return {
        status: typeof obj.status === 'number' ? obj.status : status,
        code: typeof obj.code === 'string' ? obj.code : undefined,
        title: typeof obj.title === 'string' ? obj.title : undefined,
        detail: typeof obj.detail === 'string' ? obj.detail : undefined,
        request_id: typeof obj.request_id === 'string' ? obj.request_id : undefined,
        errors: Array.isArray(obj.errors) ? (obj.errors as FieldProblem[]) : [],
    };
}

async function parseBody(response: Response): Promise<unknown> {
    if (response.status === 204) {
        return null;
    }
    const type = response.headers.get('content-type') ?? '';
    if (type.includes('json')) {
        return response.json().catch(() => null);
    }
    const text = await response.text().catch(() => '');
    return text.length > 0 ? text : null;
}

async function send<T>(
    method: string,
    path: string,
    payload: BodyInit | undefined,
    opts: RequestOptions,
): Promise<ApiResult<T>> {
    const headers: Record<string, string> = { ...(opts.headers ?? {}) };
    if (opts.csrf) {
        headers['X-CSRF-Token'] = opts.csrf;
    }
    let response: Response;
    try {
        response = await fetch(path, {
            method,
            headers,
            body: payload,
            credentials: 'same-origin',
        });
    } catch {
        if (!opts.quiet) {
            toast.error('Network error — the request did not reach the server.');
        }
        return { ok: false, status: 0, data: null, error: { status: 0, detail: 'Network error' } };
    }
    const data = await parseBody(response);
    if (!response.ok) {
        const error = toError(response.status, data);
        if (!opts.quiet) {
            const detail = error.detail ?? error.title ?? `Request failed (${response.status}).`;
            toast.error(detail, error.code ? { description: error.code } : undefined);
        }
        // An expired/invalid console session cannot be recovered from inside a
        // page: send the browser to the login screen (05 §4.2).
        if (
            response.status === 401 &&
            typeof window !== 'undefined' &&
            window.location.pathname !== '/console/login'
        ) {
            window.location.assign('/console/login');
        }
        return { ok: false, status: response.status, data: null, error };
    }
    return { ok: true, status: response.status, data: data as T | null, error: null };
}

function jsonBody(body: unknown): { payload: BodyInit | undefined; contentType?: string } {
    if (body === undefined) {
        return { payload: undefined };
    }
    return {
        payload: JSON.stringify(body),
        contentType: 'application/json',
    };
}

export function apiGet<T = unknown>(path: string, opts: RequestOptions = {}): Promise<ApiResult<T>> {
    return send<T>('GET', path, undefined, opts);
}

export function apiPost<T = unknown>(
    path: string,
    body: unknown,
    opts: RequestOptions = {},
): Promise<ApiResult<T>> {
    const { payload, contentType } = jsonBody(body);
    return send<T>('POST', path, payload, {
        ...opts,
        headers: contentType
            ? { 'content-type': contentType, ...(opts.headers ?? {}) }
            : opts.headers,
    });
}

export function apiPut<T = unknown>(
    path: string,
    body: unknown,
    opts: RequestOptions = {},
): Promise<ApiResult<T>> {
    const { payload, contentType } = jsonBody(body);
    return send<T>('PUT', path, payload, {
        ...opts,
        headers: contentType
            ? { 'content-type': contentType, ...(opts.headers ?? {}) }
            : opts.headers,
    });
}

export function apiPatch<T = unknown>(
    path: string,
    body: unknown,
    opts: RequestOptions = {},
): Promise<ApiResult<T>> {
    const { payload, contentType } = jsonBody(body);
    return send<T>('PATCH', path, payload, {
        ...opts,
        headers: contentType
            ? { 'content-type': contentType, ...(opts.headers ?? {}) }
            : opts.headers,
    });
}

export function apiDelete<T = unknown>(path: string, opts: RequestOptions = {}): Promise<ApiResult<T>> {
    return send<T>('DELETE', path, undefined, opts);
}

/** POST multipart/form-data (browser sets the boundary header). */
export function apiUpload<T = unknown>(
    path: string,
    form: FormData,
    opts: RequestOptions = {},
): Promise<ApiResult<T>> {
    return send<T>('POST', path, form, opts);
}

/** POST a raw text body with an explicit content-type (e.g. text/csv). */
export function apiText<T = unknown>(
    path: string,
    body: string,
    contentType: string,
    opts: RequestOptions = {},
): Promise<ApiResult<T>> {
    return send<T>('POST', path, body, {
        ...opts,
        headers: { 'content-type': contentType, ...(opts.headers ?? {}) },
    });
}
