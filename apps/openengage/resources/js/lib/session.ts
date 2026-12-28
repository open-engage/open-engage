import { usePage } from '@inertiajs/react';

import type { SessionInfo } from './types';

export function useSession(): SessionInfo | undefined {
    const page = usePage();
    return (page.props as unknown as { session?: SessionInfo }).session;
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
