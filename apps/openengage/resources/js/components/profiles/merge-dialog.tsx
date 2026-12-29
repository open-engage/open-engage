import * as React from 'react';

import { router } from '@inertiajs/react';

import { apiPost } from '../../lib/api';
import type { ApiErrorInfo } from '../../lib/api';
import { toast } from '../../lib/toast';
import type { JsonObject } from '../../lib/types';
import { Button } from '../ui/button';
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '../ui/dialog';
import { Input } from '../ui/input';
import { Field, ProblemAlert, fieldMessage } from '../forms';
import { DefinitionList, asObject } from '../shared';
import { validateMergeTarget, validateUnmergeId } from './actions';

interface MergePreview {
    dry_run: boolean;
    merge_id?: string | null;
    source_user_id: string;
    target_user_id: string;
    moved?: JsonObject;
    conflicts?: string[];
    [key: string]: unknown;
}

interface MergeProps {
    userId: string;
    csrf: string | null | undefined;
    open: boolean;
    onOpenChange: (open: boolean) => void;
}

export function MergeDialog({ userId, csrf, open, onOpenChange }: MergeProps) {
    const [target, setTarget] = React.useState('');
    const [reason, setReason] = React.useState('');
    const [preview, setPreview] = React.useState<MergePreview | null>(null);
    const [error, setError] = React.useState<ApiErrorInfo | null>(null);
    const [busy, setBusy] = React.useState(false);

    React.useEffect(() => {
        if (open) {
            setTarget('');
            setReason('');
            setPreview(null);
            setError(null);
        }
    }, [open]);

    const run = async (dryRun: boolean) => {
        setError(null);
        const validation = validateMergeTarget(target);
        if (validation) {
            setError(validation);
            return;
        }
        const normalizedTarget = target.trim();
        setBusy(true);
        const body: Record<string, unknown> = {
            source_user_id: userId,
            target_user_id: normalizedTarget,
            dry_run: dryRun,
        };
        if (reason.trim()) {
            body.reason = reason.trim();
        }
        const result = await apiPost<MergePreview>('/v1/profiles/merge', body, { csrf, quiet: true });
        setBusy(false);
        if (!result.ok || !result.data) {
            setError(result.error);
            setPreview(null);
            return;
        }
        if (dryRun) {
            setPreview(result.data);
            toast.success('Dry run ready — review the moved counts before merging.');
        } else {
            toast.success('Profiles merged.');
            onOpenChange(false);
            setPreview(null);
            router.visit(`/profiles/${normalizedTarget}`);
        }
    };

    return (
        <Dialog open={open} onOpenChange={onOpenChange}>
            <DialogContent className="sm:max-w-xl">
                <DialogHeader>
                    <DialogTitle>Merge profile</DialogTitle>
                    <DialogDescription>
                        Merges <code className="font-mono text-xs">{userId}</code> (source) into another profile
                        (target). Run a dry run first to see what moves and which identifier conflicts exist.
                    </DialogDescription>
                </DialogHeader>
                <form
                    onSubmit={(event) => {
                        event.preventDefault();
                        void run(false);
                    }}
                    className="space-y-4"
                >
                    <Field label="Target user_id" htmlFor="merge-target" error={fieldMessage(error, 'target_user_id')}>
                        <Input
                            id="merge-target"
                            value={target}
                            onChange={(event) => {
                                setTarget(event.target.value);
                                setPreview(null);
                            }}
                            placeholder="usr_…"
                            className="font-mono text-xs"
                            required
                        />
                    </Field>
                    <Field label="Reason (optional)" htmlFor="merge-reason" error={fieldMessage(error, 'reason')}>
                        <Input
                            id="merge-reason"
                            value={reason}
                            onChange={(event) => setReason(event.target.value)}
                            maxLength={500}
                        />
                    </Field>
                    {preview ? (
                        <div className="rounded-md border bg-muted/40 p-3 text-sm">
                            <p className="font-medium">Dry run: what would move</p>
                            <DefinitionList
                                items={Object.entries(asObject(preview.moved)).map(([key, value]) => [
                                    key,
                                    String(value),
                                ])}
                            />
                            {(preview.conflicts?.length ?? 0) > 0 ? (
                                <p className="mt-2 text-xs text-destructive">
                                    Conflicts: {preview.conflicts?.join(', ')}
                                </p>
                            ) : (
                                <p className="mt-2 text-xs text-muted-foreground">No type conflicts.</p>
                            )}
                        </div>
                    ) : null}
                    <ProblemAlert error={error} />
                    <DialogFooter className="justify-between gap-2 sm:justify-between">
                        <Button
                            type="button"
                            variant="outline"
                            disabled={busy || !target.trim()}
                            onClick={() => void run(true)}
                        >
                            {busy ? 'Working…' : 'Dry run'}
                        </Button>
                        <div className="flex gap-2">
                            <Button type="button" variant="outline" onClick={() => onOpenChange(false)} disabled={busy}>
                                Cancel
                            </Button>
                            <Button type="submit" disabled={busy || !target.trim() || !preview}>
                                {busy ? 'Merging…' : 'Merge into target'}
                            </Button>
                        </div>
                    </DialogFooter>
                </form>
            </DialogContent>
        </Dialog>
    );
}

interface UnmergeProps {
    csrf: string | null | undefined;
    open: boolean;
    onOpenChange: (open: boolean) => void;
}

export function UnmergeDialog({ csrf, open, onOpenChange }: UnmergeProps) {
    const [mergeId, setMergeId] = React.useState('');
    const [reason, setReason] = React.useState('');
    const [error, setError] = React.useState<ApiErrorInfo | null>(null);
    const [busy, setBusy] = React.useState(false);

    React.useEffect(() => {
        if (open) {
            setMergeId('');
            setReason('');
            setError(null);
        }
    }, [open]);

    const submit = async (event: React.FormEvent) => {
        event.preventDefault();
        setError(null);
        const validation = validateUnmergeId(mergeId);
        if (validation) {
            setError(validation);
            return;
        }
        const body: Record<string, unknown> = {};
        if (reason.trim()) {
            body.reason = reason.trim();
        }
        setBusy(true);
        const result = await apiPost<JsonObject>(`/v1/profiles/merges/${mergeId.trim()}/unmerge`, body, {
            csrf,
            quiet: true,
        });
        setBusy(false);
        if (result.ok) {
            toast.success('Merge reverted.');
            onOpenChange(false);
            router.reload();
        } else {
            setError(result.error);
        }
    };

    return (
        <Dialog open={open} onOpenChange={onOpenChange}>
            <DialogContent>
                <DialogHeader>
                    <DialogTitle>Unmerge a merge</DialogTitle>
                    <DialogDescription>
                        Restores the source profile from its snapshot and moves back the merged identifiers. Only the
                        latest merge of a pair can be reverted within 30 days.
                    </DialogDescription>
                </DialogHeader>
                <form onSubmit={(event) => void submit(event)} className="space-y-4">
                    <Field
                        label="merge_id"
                        htmlFor="unmerge-id"
                        hint="Found in the merge response or the audit log (profile.merged)."
                        error={fieldMessage(error, 'merge_id')}
                    >
                        <Input
                            id="unmerge-id"
                            value={mergeId}
                            onChange={(event) => setMergeId(event.target.value)}
                            placeholder="00000000-0000-0000-0000-000000000000"
                            className="font-mono text-xs"
                            required
                        />
                    </Field>
                    <Field label="Reason (optional)" htmlFor="unmerge-reason" error={fieldMessage(error, 'reason')}>
                        <Input
                            id="unmerge-reason"
                            value={reason}
                            onChange={(event) => setReason(event.target.value)}
                            maxLength={500}
                        />
                    </Field>
                    <ProblemAlert error={error} />
                    <DialogFooter>
                        <Button type="button" variant="outline" onClick={() => onOpenChange(false)} disabled={busy}>
                            Cancel
                        </Button>
                        <Button type="submit" disabled={busy || !mergeId.trim()}>
                            {busy ? 'Reverting…' : 'Unmerge'}
                        </Button>
                    </DialogFooter>
                </form>
            </DialogContent>
        </Dialog>
    );
}
