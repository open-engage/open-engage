import * as React from 'react';

import { router } from '@inertiajs/react';

import { apiDelete, apiGet } from '../../lib/api';
import type { ApiErrorInfo } from '../../lib/api';
import { toast } from '../../lib/toast';
import { ConfirmDialog } from '../confirm-dialog';

interface Props {
    userId: string;
    csrf: string | null | undefined;
    open: boolean;
    onOpenChange: (open: boolean) => void;
    displayName?: string | null;
    eventCount?: number;
    tokenCount?: number;
    /** Called with the job payload after the saga is accepted (no navigation). */
    onErased?: (payload: unknown) => void;
}

export function ErasureDialog({
    userId,
    csrf,
    open,
    onOpenChange,
    displayName,
    eventCount,
    tokenCount,
    onErased,
}: Props) {
    const [error, setError] = React.useState<ApiErrorInfo | null>(null);
    const [busy, setBusy] = React.useState(false);

    React.useEffect(() => {
        if (open) {
            setError(null);
        }
    }, [open]);

    const confirm = async () => {
        setBusy(true);
        setError(null);
        const result = await apiDelete(`/v1/profiles/${userId}`, { csrf, quiet: true });
        if (!result.ok) {
            setBusy(false);
            setError(result.error);
            return;
        }
        const payload = result.data as
            | { job_id?: string; request_id?: string; status?: string; error?: string | null }
            | undefined;
        const jobId = payload?.job_id ?? payload?.request_id;
        // Poll the erasure saga instead of fire-and-forget: the dialog stays
        // open (busy) until a terminal status, bounded at ~60s.
        let lastStatus = payload?.status ?? 'queued';
        let lastError = payload?.error ?? null;
        if (jobId) {
            for (let attempt = 0; attempt < 30; attempt += 1) {
                if (['completed', 'failed', 'cancelled'].includes(lastStatus)) break;
                await new Promise((resolve) => window.setTimeout(resolve, 2000));
                const poll = await apiGet<{ status?: string; error?: string | null }>(`/v1/privacy/erasure/${jobId}`, {
                    quiet: true,
                });
                if (poll.ok && poll.data?.status) {
                    lastStatus = poll.data.status;
                    lastError = poll.data.error ?? null;
                }
            }
        }
        setBusy(false);
        if (['failed', 'cancelled'].includes(lastStatus)) {
            setError({
                detail: `Erasure ${lastStatus}${lastError ? `: ${lastError}` : ''}. Track it in Privacy.`,
                code: 'erasure_failed',
            });
            return;
        }
        if (lastStatus === 'completed') {
            toast.success('Profile erased.');
        } else {
            toast.success('Erasure requested. The saga continues in the background.', {
                description: jobId
                    ? `Job ${jobId} · ${lastStatus} — track progress in Privacy.`
                    : `Track progress for ${userId} in Privacy.`,
            });
        }
        onOpenChange(false);
        if (onErased) {
            onErased(result.data);
        } else {
            router.reload({ preserveUrl: true });
        }
    };

    return (
        <ConfirmDialog
            open={open}
            onOpenChange={onOpenChange}
            title="Permanently Erase Profile?"
            confirmLabel="Erase Permanently"
            expectedText="ERASE"
            expectedHint="Type ERASE to confirm"
            busy={busy}
            error={error?.detail ?? null}
            description={
                <span className="flex flex-col gap-3">
                    <span>
                        This irreversible GDPR/CCPA erasure purges all PII, event history, and channel tokens from
                        primary storage and queues.
                    </span>
                    <span className="block border border-destructive/20 bg-destructive-tint p-3 font-mono text-xs text-on-destructive-tint tabular-nums">
                        <span className="block font-medium text-on-destructive-tint">
                            Erasure Scope:{' '}
                            {displayName && displayName !== userId ? `${displayName} (${userId})` : userId}
                        </span>
                        <span className="block">
                            1 profile record · {(eventCount ?? 0).toLocaleString()} timeline events ·{' '}
                            {(tokenCount ?? 0).toLocaleString()} push tokens
                        </span>
                    </span>
                    <span className="block text-xs text-muted-foreground">
                        The server re-validates the profile identity and erases only this exact record. The operation
                        runs asynchronously and is audit-logged.
                    </span>
                </span>
            }
            onConfirm={() => void confirm()}
        />
    );
}
