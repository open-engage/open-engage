import { toast } from 'sonner';

import type { ErrorInfo } from './types';

type ApiResult = { ok: boolean; status: number; data: unknown };

async function apiCall(
    method: string,
    path: string,
    body: unknown,
    csrf?: string | null,
): Promise<ApiResult> {
    const headers: Record<string, string> = { 'content-type': 'application/json' };
    if (csrf) {
        headers['X-CSRF-Token'] = csrf;
    }
    let response: Response;
    try {
        response = await fetch(path, {
            method,
            headers,
            body: body === undefined ? undefined : JSON.stringify(body),
            credentials: 'same-origin',
        });
    } catch {
        toast.error('Network error — the request did not reach the server.');
        return { ok: false, status: 0, data: null };
    }
    const data: unknown = await response.json().catch(() => null);
    if (!response.ok) {
        const problem = data as ErrorInfo | null;
        const detail = problem?.detail ?? problem?.title ?? `Request failed (${response.status}).`;
        toast.error(detail, problem?.code ? { description: problem.code } : undefined);
    }
    return { ok: response.ok, status: response.status, data };
}

/** POST JSON to an existing /v1 endpoint (browser-session actions only). */
export function apiPost(path: string, body: unknown, csrf?: string | null): Promise<ApiResult> {
    return apiCall('POST', path, body, csrf);
}

/** PATCH JSON to an existing /v1 endpoint (browser-session actions only). */
export function apiPatch(path: string, body: unknown, csrf?: string | null): Promise<ApiResult> {
    return apiCall('PATCH', path, body, csrf);
}

/** DELETE an existing /v1 endpoint (browser-session actions only). */
export function apiDelete(path: string, csrf?: string | null): Promise<ApiResult> {
    return apiCall('DELETE', path, undefined, csrf);
}
