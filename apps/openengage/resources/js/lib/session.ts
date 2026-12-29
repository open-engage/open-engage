import * as React from 'react';

import { usePage } from '@inertiajs/react';

import type { SessionInfo } from './types';

export const ROLE_PREVIEW_STORAGE_KEY = 'oe:role-preview';

export type PreviewRole = 'admin' | 'growth' | 'analyst';

export interface RolePreviewOption {
    value: PreviewRole;
    label: string;
    description: string;
    scopes: string[];
}

/** Preview roles can only reduce the effective session capability set. */
export const ROLE_PREVIEW_OPTIONS: RolePreviewOption[] = [
    {
        value: 'admin',
        label: 'Admin (Full Access)',
        description: 'Operational scopes only; owner-only account, key and limit actions stay gated.',
        scopes: ['read', 'ingest:write', 'import:manage', 'privacy:erase', 'admin'],
    },
    {
        value: 'growth',
        label: 'Growth / CRM',
        description: 'Read, author, import and operate sends; no privacy erase or owner actions.',
        // Mirrors the server Growth role ceiling (domain Role::Growth).
        scopes: ['read', 'ingest:write', 'import:manage', 'admin'],
    },
    {
        value: 'analyst',
        label: 'Analyst (Read-Only)',
        description: 'Read-only visibility across dashboard screens.',
        scopes: ['read'],
    },
];

let previewRole: PreviewRole | null = null;
const listeners = new Set<() => void>();

if (typeof window !== 'undefined') {
    try {
        const stored = window.sessionStorage.getItem(ROLE_PREVIEW_STORAGE_KEY);
        previewRole = ROLE_PREVIEW_OPTIONS.some((option) => option.value === stored)
            ? (stored as PreviewRole)
            : null;
    } catch {
        previewRole = null;
    }
}

export function getPreviewRole(): PreviewRole | null {
    return previewRole;
}

export function setPreviewRole(role: PreviewRole | null): void {
    previewRole = role;
    try {
        if (role) {
            window.sessionStorage.setItem(ROLE_PREVIEW_STORAGE_KEY, role);
        } else {
            window.sessionStorage.removeItem(ROLE_PREVIEW_STORAGE_KEY);
        }
    } catch {
        // Preview persistence is best-effort when storage is blocked.
    }
    for (const listener of listeners) {
        listener();
    }
}

function subscribe(listener: () => void) {
    listeners.add(listener);
    return () => {
        listeners.delete(listener);
    };
}

export function usePreviewRole(): PreviewRole | null {
    return React.useSyncExternalStore(
        subscribe,
        () => previewRole,
        () => null,
    );
}

/** Intersect the server principal with the selected preview ceiling. */
export function applyRolePreview(session: SessionInfo | undefined): SessionInfo | undefined {
    if (!session || !previewRole) {
        return session;
    }
    const option = ROLE_PREVIEW_OPTIONS.find((entry) => entry.value === previewRole);
    if (!option) {
        return session;
    }
    const actual = new Set(session.scopes ?? []);
    const reduced = option.scopes.filter((scope) => actual.has(scope));
    return {
        ...session,
        role: option.value,
        scopes: reduced,
        preview_role: option.value,
        preview_label: option.label,
    };
}

/** True when the preview only reduced (never added) server capabilities. */
export function previewReducesOnly(actualScopes: string[], option: RolePreviewOption): boolean {
    return option.scopes.every((scope) => actualScopes.includes(scope));
}

/** Server principal before any preview reduction (for menu capability checks). */
export function useRawSession(): SessionInfo | undefined {
    const page = usePage();
    return (page.props as unknown as { session?: SessionInfo }).session;
}

export function useSession(): SessionInfo | undefined {
    const page = usePage();
    const session = (page.props as unknown as { session?: SessionInfo }).session;
    const preview = usePreviewRole();
    return React.useMemo(() => {
        if (!session || !preview) {
            return session;
        }
        const option = ROLE_PREVIEW_OPTIONS.find((entry) => entry.value === preview);
        if (!option) {
            return session;
        }
        // Only reduce: any capability the server did not grant stays absent.
        const actual = new Set(session.scopes ?? []);
        return {
            ...session,
            role: option.value,
            scopes: option.scopes.filter((scope) => actual.has(scope)),
            preview_role: option.value,
            preview_label: option.label,
        };
    }, [session, preview]);
}

export function hasScope(session: SessionInfo | undefined, scope: string): boolean {
    return Boolean(session?.scopes?.includes(scope));
}

export interface Permissions {
    session: SessionInfo | undefined;
    csrf: string | null;
    canManage: boolean;
    canImport: boolean;
    canErase: boolean;
    canUnmask: boolean;
    role: string | null;
}

/** Role/scope helpers derived from the server-provided session principal. */
export function usePermissions(): Permissions {
    const session = useSession();
    return {
        session,
        csrf: session?.csrf ?? null,
        canManage: hasScope(session, 'admin'),
        canImport: hasScope(session, 'import:manage'),
        canErase: hasScope(session, 'privacy:erase'),
        canUnmask: Boolean(session?.can_unmask),
        role: session?.role ?? null,
    };
}
