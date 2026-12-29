import * as React from 'react';

import { Head, Link, router } from '@inertiajs/react';
import { ArrowClockwiseIcon, ArrowLeftIcon, FloppyDiskIcon, WarningCircleIcon } from '@phosphor-icons/react';

import DashboardLayout from '../../layouts/DashboardLayout';
import { apiPatch, apiPost } from '../../lib/api';
import type { ApiErrorInfo } from '../../lib/api';
import { usePermissions } from '../../lib/session';
import { buildRule, defaultRuleDraft, parseRule, serializeDraft } from '../../lib/segmentRule/model';
import type { SegmentCatalog } from '../../lib/segmentRule/model';
import { parseJsonRule, useRuleComposer } from '../../lib/segmentRule/useRuleComposer';
import {
    creationKindFromSegment,
    draftPreviewCopy,
    originLabel,
    segmentCreationPayload,
    segmentLifecycle,
} from '../../lib/segmentLifecycle';
import type { SegmentCreationKind } from '../../lib/segmentLifecycle';
import { toast } from '../../lib/toast';
import type { ErrorInfo, MemberRow, Segment, SessionInfo } from '../../lib/types';
import { ConfirmDialog } from '../../components/confirm-dialog';
import { RuleEditor } from '../../components/segments/RuleEditor';
import { Field, ProblemAlert, fieldMessage } from '../../components/forms';
import { Alert, AlertDescription, AlertTitle } from '../../components/ui/alert';
import { Badge } from '../../components/ui/badge';
import { Button } from '../../components/ui/button';
import { Input } from '../../components/ui/input';
import { Textarea } from '../../components/ui/textarea';
import { ErrorState, Ts, asObject } from '../../components/shared';
import { cn } from '../../lib/utils';

interface Preview {
    count: number;
    count_exact?: boolean;
    profiles_evaluated: number;
    profile_total?: number;
    partial_coverage?: boolean;
    duration_ms?: number;
    reachable_counts?: { email?: number; sms?: number; webhook?: number; push?: number };
    channel_reachability?: Record<
        string,
        { reachable?: number; contact_missing?: number; suppressed?: number; consent_not_granted?: number }
    >;
    sample: MemberRow[];
    [key: string]: unknown;
}

interface Props {
    segment?: Segment | null;
    error?: ErrorInfo;
    session?: SessionInfo;
    retention_days?: number;
    catalog?: SegmentCatalog | null;
}

function initialRuleText(raw: unknown): string {
    if (raw === undefined || raw === null) {
        return JSON.stringify(serializeDraft(defaultRuleDraft()), null, 2);
    }
    const parsed = parseRule(raw);
    if (parsed) {
        return JSON.stringify(serializeDraft(parsed), null, 2);
    }
    return JSON.stringify(raw, null, 2);
}

function sampleName(row: MemberRow): string {
    const attrs = asObject(row.attributes);
    for (const key of ['name', 'full_name', 'display_name']) {
        if (typeof attrs[key] === 'string' && String(attrs[key]).trim()) return String(attrs[key]).trim();
    }
    return row.user_id;
}

/** Count leaf-level differences between two rule drafts (groups recurse). */
function countRuleDiff(before: unknown, after: unknown): number {
    if (JSON.stringify(before) === JSON.stringify(after)) return 0;
    const b = before as { combinator?: string; children?: unknown[] } | null;
    const a = after as { combinator?: string; children?: unknown[] } | null;
    if (
        b &&
        a &&
        typeof b === 'object' &&
        typeof a === 'object' &&
        Array.isArray(b.children) &&
        Array.isArray(a.children)
    ) {
        let changed = b.combinator !== a.combinator ? 1 : 0;
        const max = Math.max(b.children.length, a.children.length);
        for (let index = 0; index < max; index += 1) {
            changed +=
                index >= b.children.length || index >= a.children.length
                    ? 1
                    : countRuleDiff(b.children[index], a.children[index]);
        }
        return changed;
    }
    return 1;
}

function sampleMeta(row: MemberRow): string {
    const attrs = asObject(row.attributes);
    const country = typeof attrs.country === 'string' ? attrs.country : null;
    const ltv = typeof attrs.ltv === 'number' ? `$${attrs.ltv.toLocaleString()}` : null;
    return [country, ltv].filter(Boolean).join(' · ') || row.user_id.slice(0, 12);
}

export default function SegmentBuilder({ segment, error, retention_days, catalog = null }: Props) {
    const { csrf, canManage } = usePermissions();
    const isEdit = Boolean(segment);
    const lifecycle = React.useMemo(() => segmentLifecycle(segment), [segment]);
    const initialChoice = segment ? creationKindFromSegment(segment) : null;
    const [choice, setChoice] = React.useState<SegmentCreationKind | null>(initialChoice);
    const [name, setName] = React.useState(segment?.name ?? '');
    const [description, setDescription] = React.useState(segment?.description ?? '');
    const rule = useRuleComposer(segment?.rule, retention_days);
    const [errorState, setErrorState] = React.useState<ApiErrorInfo | null>(null);
    const [busy, setBusy] = React.useState(false);
    const [preview, setPreview] = React.useState<Preview | null>(null);
    const [previewBusy, setPreviewBusy] = React.useState(false);
    const [previewError, setPreviewError] = React.useState<ApiErrorInfo | null>(null);
    const [discardOpen, setDiscardOpen] = React.useState(false);

    const ruleBased = isEdit ? Boolean(lifecycle?.isDynamic) : choice === 'dynamic' || choice === 'snapshot';
    const choosingType = !isEdit && choice === null;
    const isSnapshotChoice = isEdit ? Boolean(lifecycle?.isSnapshot) : choice === 'snapshot';

    const initialRef = React.useRef({
        name: segment?.name ?? '',
        description: segment?.description ?? '',
        choice: initialChoice,
        rule: initialRuleText(segment?.rule),
    });

    const currentRuleText = rule.mode === 'json' ? rule.jsonText : JSON.stringify(serializeDraft(rule.draft), null, 2);

    const dirty =
        name !== initialRef.current.name ||
        description !== initialRef.current.description ||
        choice !== initialRef.current.choice ||
        (ruleBased && currentRuleText !== initialRef.current.rule);

    const modifiedRuleCount = React.useMemo(() => {
        if (!dirty) return 0;
        if (!ruleBased) return 0;
        if (rule.mode === 'json') {
            return rule.jsonText !== initialRef.current.rule ? 1 : 0;
        }
        const initialParsed = parseRule(segment?.rule ?? serializeDraft(defaultRuleDraft()));
        const before = initialParsed ? serializeDraft(initialParsed) : serializeDraft(defaultRuleDraft());
        return countRuleDiff(before, serializeDraft(rule.draft));
    }, [ruleBased, dirty, rule.draft, rule.mode, rule.jsonText, segment?.rule]);

    const discardDescription = React.useMemo(() => {
        const parts: string[] = [];
        if (modifiedRuleCount > 0) {
            parts.push(`${modifiedRuleCount} modified rule${modifiedRuleCount === 1 ? '' : 's'}`);
        }
        if (name !== initialRef.current.name) parts.push('the name');
        if (description !== initialRef.current.description) parts.push('the description');
        if (choice !== initialRef.current.choice) parts.push('the segment type');
        const what = parts.length > 0 ? parts.join(' and ') : 'changes';
        return `You have unsaved changes (${what}) in ${segment?.name ?? 'this segment'} that have not been saved.`;
    }, [description, choice, modifiedRuleCount, name, segment?.name]);

    const allowLeaveRef = React.useRef(false);
    const pendingUrlRef = React.useRef<string | null>(null);

    React.useEffect(() => {
        if (!dirty) {
            return;
        }
        const handler = (event: BeforeUnloadEvent) => {
            if (allowLeaveRef.current) return;
            event.preventDefault();
            event.returnValue = '';
        };
        window.addEventListener('beforeunload', handler);
        const removeBefore = router.on('before', (event) => {
            if (allowLeaveRef.current) {
                return true;
            }
            const visit = (event as CustomEvent<{ visit?: { url?: URL } }>).detail?.visit;
            pendingUrlRef.current = visit?.url?.toString() ?? null;
            setDiscardOpen(true);
            return false;
        });
        return () => {
            window.removeEventListener('beforeunload', handler);
            removeBefore();
        };
    }, [dirty]);

    const built = React.useMemo(() => {
        if (!ruleBased) {
            return { ok: true as const, rule: undefined as unknown };
        }
        if (rule.mode === 'json') {
            const parsed = parseJsonRule(rule.jsonText);
            if (!parsed.ok) {
                return { ok: false as const, issues: [], jsonError: parsed.error };
            }
            if (!parsed.draft) {
                return { ok: true as const, rule: parsed.raw };
            }
            const outcome = buildRule(parsed.draft, retention_days);
            return outcome.ok ? { ok: true as const, rule: parsed.raw } : outcome;
        }
        return buildRule(rule.draft, retention_days);
    }, [ruleBased, rule.mode, rule.jsonText, rule.draft, retention_days]);

    const [refresh, setRefresh] = React.useState(0);
    React.useEffect(() => {
        setPreview(null);
        setPreviewError(null);
        setPreviewBusy(false);
        if (!ruleBased || !built.ok) {
            return;
        }
        const controller = new AbortController();
        const { signal } = controller;
        const timer = window.setTimeout(async () => {
            setPreviewBusy(true);
            const result = await apiPost<Preview>(
                '/v1/segments/preview',
                { rule: built.rule, limit: 6 },
                { csrf, quiet: true, signal },
            );
            if (signal.aborted) {
                return;
            }
            setPreviewBusy(false);
            if (result.ok && result.data) {
                setPreview(result.data);
            } else {
                setPreviewError(result.error ?? { detail: 'Could not load the preview.' });
            }
        }, 500);
        return () => {
            window.clearTimeout(timer);
            controller.abort();
        };
    }, [ruleBased, built, csrf, refresh]);

    const backHref = segment ? `/segments/${segment.segment_id}` : '/segments';
    const leave = () => {
        allowLeaveRef.current = true;
        router.visit(pendingUrlRef.current ?? backHref);
        pendingUrlRef.current = null;
    };
    const requestLeave = () => {
        if (dirty) {
            setDiscardOpen(true);
        } else {
            leave();
        }
    };

    const save = async (event?: React.FormEvent) => {
        event?.preventDefault();
        setErrorState(null);
        if (!canManage) {
            return;
        }
        if (!isEdit && choice === null) {
            setErrorState({ detail: 'Choose a segment type before saving.', code: 'invalid_payload' });
            return;
        }
        // Attempting the build marks the composer attempted so inline field
        // issues render under their controls (Save stays clickable).
        const outcome = ruleBased ? rule.build() : ({ ok: true as const, rule: undefined } as const);
        if (!outcome.ok) {
            if ('jsonError' in outcome && outcome.jsonError) {
                setErrorState({ detail: outcome.jsonError, code: 'invalid_rule' });
            }
            return;
        }
        if (!name.trim()) {
            setErrorState({
                detail: 'Segment name is required.',
                code: 'invalid_payload',
                errors: [{ field: 'name', message: 'Segment name is required.' }],
            });
            document.getElementById('segment-name')?.focus();
            return;
        }
        const body: Record<string, unknown> = {
            name: name.trim(),
            description: description.trim() ? description.trim() : null,
        };
        if (isEdit && ruleBased) {
            body.rule = outcome.rule;
        }
        setBusy(true);
        const result = segment
            ? await apiPatch<Segment>(`/v1/segments/${segment.segment_id}`, body, { csrf, quiet: true })
            : await apiPost<Segment>(
                  '/v1/segments',
                  {
                      ...body,
                      ...segmentCreationPayload(choice ?? 'dynamic', outcome.rule),
                  },
                  { csrf, quiet: true },
              );
        setBusy(false);
        if (result.ok && result.data) {
            const createdMessage =
                choice === 'dynamic'
                    ? 'Dynamic segment created. Membership is building.'
                    : choice === 'snapshot'
                      ? 'Static snapshot created. Membership is building.'
                      : 'Static CSV list created. Upload members when ready.';
            const updatedMessage = lifecycle?.isFrozen
                ? 'Segment details updated.'
                : 'Dynamic segment updated. Membership will refresh.';
            toast.success(segment ? updatedMessage : createdMessage);
            allowLeaveRef.current = true;
            router.visit(`/segments/${result.data.segment_id}`, {
                preserveState: false,
                onFinish: () => { allowLeaveRef.current = false; },
            });
        } else {
            setErrorState(result.error);
        }
    };

    if (error || (isEdit && !segment)) {
        return (
            <DashboardLayout>
                <Head title="Segment builder" />
                <h1 id="page-heading" className="mb-4 font-heading text-[24px] leading-8 font-semibold">
                    Segment builder
                </h1>
                <ErrorState error={error ?? { status: 404, code: 'segment_not_found', detail: 'Segment not found.' }} />
            </DashboardLayout>
        );
    }

    const reachable = preview?.reachable_counts ?? {};
    const eventIssues = rule.attempted && !built.ok && 'issues' in built ? built.issues : [];
    const previewCopy = preview ? draftPreviewCopy(preview) : null;
    const saveLabel = isEdit
        ? 'Save changes'
        : choice === 'dynamic'
          ? 'Create dynamic segment'
          : choice === 'snapshot'
            ? 'Create static snapshot'
            : 'Create static CSV list';
    const nameInlineError = fieldMessage(errorState, 'name');
    const alertError = (() => {
        if (!errorState || !nameInlineError) return errorState;
        const rest = (errorState.errors ?? []).filter((entry) => entry.field !== 'name');
        if (rest.length === 0 && (errorState.detail ?? errorState.title) === nameInlineError) {
            return null;
        }
        return rest.length === errorState.errors?.length ? errorState : { ...errorState, errors: rest };
    })();

    return (
        <DashboardLayout>
            <Head title={segment ? `Edit ${segment.name}` : 'New segment'} />
            <div className="mb-4 flex flex-col items-start justify-between gap-3 sm:flex-row sm:gap-4">
                <div className="flex w-full min-w-0 flex-col gap-1 sm:flex-1">
                    <div className="flex flex-wrap items-center gap-2">
                        {canManage && !choosingType ? (
                            <>
                                <h1 id="page-heading" tabIndex={-1} className="sr-only">
                                    {name.trim() || (segment ? segment.name : 'New segment')}
                                </h1>
                                <Input
                                    id="segment-name"
                                    value={name}
                                    onChange={(event) => setName(event.target.value)}
                                    placeholder="New segment"
                                    maxLength={200}
                                    aria-label="Segment name"
                                    aria-invalid={fieldMessage(errorState, 'name') ? true : undefined}
                                    aria-describedby={
                                        fieldMessage(errorState, 'name') ? 'segment-name-error' : undefined
                                    }
                                    className="segment-title h-9 min-w-0 flex-auto border-transparent bg-transparent px-0 font-heading text-[20px] focus-visible:border-ring aria-invalid:border-destructive sm:min-w-48 sm:flex-1 md:text-[24px] leading-8 font-semibold tracking-[-0.4px] text-foreground outline-none hover:border-border sm:max-w-md"
                                />
                            </>
                        ) : (
                            <h1
                                id="page-heading"
                                tabIndex={-1}
                                className="font-heading text-[24px] leading-8 font-semibold tracking-[-0.4px] text-foreground outline-none"
                            >
                                {segment ? segment.name : 'New segment'}
                            </h1>
                        )}
                        {dirty ? (
                            <span className="rounded-sm bg-warning-tint px-2 py-1 text-[12px] leading-none text-on-warning-tint">
                                Unsaved Changes
                            </span>
                        ) : segment && lifecycle ? (
                            <Badge variant="secondary">{originLabel(lifecycle.origin)}</Badge>
                        ) : null}
                    </div>
                    {fieldMessage(errorState, 'name') ? (
                        <p id="segment-name-error" className="text-[12px] font-medium text-on-destructive-tint">
                            {fieldMessage(errorState, 'name')}
                        </p>
                    ) : null}
                    <p className="text-[13px] leading-5 text-muted-foreground">
                        {choosingType
                            ? 'Choose how this audience updates before defining its name and rules.'
                            : ruleBased
                              ? 'Combine profile attributes, consent and activity to define your audience.'
                              : isSnapshotChoice
                                ? 'A static snapshot keeps its captured membership. Only the name and description can change here.'
                                : 'A static CSV list holds explicit profile IDs. Add members from the segment page; rules do not update it.'}
                    </p>
                </div>
                <div className="flex items-center gap-2">
                    <Button
                        type="button"
                        variant="outline"
                        size="sm"
                        className="h-8"
                        onClick={requestLeave}
                        disabled={busy}
                    >
                        <ArrowLeftIcon data-icon="inline-start" aria-hidden="true" />
                        {choosingType ? 'Back to segments' : dirty ? 'Discard changes' : 'Back'}
                    </Button>
                    {!choosingType ? (
                        <Button
                            type="button"
                            size="sm"
                            className="h-8"
                            onClick={() => void save()}
                            disabled={busy || !canManage}
                        >
                            <FloppyDiskIcon data-icon="inline-start" aria-hidden="true" />
                            {busy ? 'Saving…' : saveLabel}
                        </Button>
                    ) : null}
                </div>
            </div>

            {dirty ? (
                <p role="status" className="sr-only">
                    {modifiedRuleCount} modified rule{modifiedRuleCount === 1 ? '' : 's'} not saved.
                </p>
            ) : null}

            {!canManage ? (
                <Alert className="mb-4">
                    <AlertTitle>Read-only view</AlertTitle>
                    <AlertDescription>
                        Saving segments requires authoring access (Admin or Growth role).
                    </AlertDescription>
                </Alert>
            ) : null}

            <ProblemAlert error={alertError} />

            {!isEdit ? (
                <section className="mb-5" aria-labelledby="segment-type-title">
                    <h2 id="segment-type-title" className="mb-2 font-heading text-[15px] leading-5 font-semibold text-foreground">
                        Choose a segment type
                    </h2>
                    <div
                        role="radiogroup"
                        aria-labelledby="segment-type-title"
                        className="grid gap-3 md:grid-cols-3"
                    >
                        {(
                            [
                                [
                                    'dynamic',
                                    'Dynamic segment',
                                    'Membership updates automatically from rules as profiles and events change. Preview is a bounded sample until the segment is saved.',
                                ],
                                [
                                    'snapshot',
                                    'Static snapshot',
                                    'Capture everyone matching a rule now into a frozen list. Later rule edits and new activity do not change it.',
                                ],
                                [
                                    'csv',
                                    'Static CSV list',
                                    'Create a frozen list, then upload existing profile user_ids from CSV. You can append more members later.',
                                ],
                            ] as Array<[SegmentCreationKind, string, string]>
                        ).map(([value, title, copy]) => {
                            const selected = choice === value;
                            return (
                                <button
                                    key={value}
                                    type="button"
                                    role="radio"
                                    aria-checked={selected}
                                    onClick={() => {
                                        setChoice(value);
                                        setErrorState(null);
                                        setPreview(null);
                                        setPreviewError(null);
                                    }}
                                    className={cn(
                                        'flex flex-col gap-1 rounded-md border p-4 text-left transition-colors focus-visible:outline-2 focus-visible:outline-ring',
                                        selected
                                            ? 'border-primary bg-primary-tint/40 ring-1 ring-primary'
                                            : 'border-border bg-card hover:bg-muted/40',
                                    )}
                                >
                                    <span className="font-heading text-[14px] leading-5 font-semibold text-foreground">
                                        {title}
                                    </span>
                                    <span className="text-[12px] leading-5 text-muted-foreground">{copy}</span>
                                </button>
                            );
                        })}
                    </div>
                </section>
            ) : null}

            {!choosingType ? (
            <div className="mt-4 grid grid-cols-1 items-start gap-4 lg:grid-cols-12">
                <div
                    className={cn(
                        'flex min-w-0 flex-col gap-4',
                        ruleBased ? 'lg:col-span-8' : 'lg:col-span-12',
                    )}
                >
                    <div className="rounded-md border border-border bg-card p-4">
                        <Field
                            label="Description (optional)"
                            htmlFor="segment-description"
                            error={fieldMessage(errorState, 'description')}
                        >
                            <Textarea
                                id="segment-description"
                                value={description}
                                onChange={(event) => setDescription(event.target.value)}
                                maxLength={1000}
                                rows={2}
                                disabled={!canManage}
                                className="resize-y"
                            />
                        </Field>
                        {isEdit && segment && lifecycle ? (
                            <p className="mt-3 text-[11px] text-muted-foreground">
                                {lifecycle.isDynamic
                                    ? `Rule version ${segment.rule_version} · edited `
                                    : lifecycle.isSnapshot
                                      ? 'Frozen snapshot · captured '
                                      : 'Frozen CSV list · created '}
                                <Ts
                                    value={
                                        lifecycle.isDynamic
                                            ? segment.updated_at
                                            : lifecycle.capturedAt ?? segment.created_at
                                    }
                                />
                                {lifecycle.isDynamic && segment.evaluated_at ? (
                                    <>
                                        {' '}· evaluated <Ts value={segment.evaluated_at} />
                                    </>
                                ) : null}
                            </p>
                        ) : null}
                    </div>

                    {ruleBased ? (
                        <>
                            {!isEdit && choice === 'snapshot' ? (
                                <p className="border border-border bg-muted/40 px-3 py-2 text-[12px] text-muted-foreground">
                                    Saving will start a full capture of everyone matching this rule into a frozen
                                    static snapshot. Membership appears after the capture completes.
                                </p>
                            ) : null}
                            <RuleEditor
                                composer={rule}
                                disabled={busy || !canManage}
                                catalog={catalog}
                                retentionDays={retention_days}
                            />

                            {eventIssues.length > 0 ? (
                                <div className="flex items-start gap-2 rounded-sm border border-destructive bg-destructive-tint/40 p-3 text-[12px] text-on-destructive-tint">
                                    <WarningCircleIcon className="mt-0.5 size-4 shrink-0" aria-hidden="true" />
                                    <div>
                                        <p className="font-medium">
                                            {eventIssues.length} rule issue{eventIssues.length === 1 ? '' : 's'} need
                                            attention before saving.
                                        </p>
                                        <ul className="mt-1 list-disc pl-4">
                                            {eventIssues.slice(0, 4).map((issue, index) => (
                                                <li key={`${issue.nodeId}-${issue.field}-${index}`}>{issue.message}</li>
                                            ))}
                                        </ul>
                                    </div>
                                </div>
                            ) : null}
                        </>
                    ) : (
                        <div className="rounded-md border border-border bg-card p-4">
                            <p className="text-sm text-muted-foreground">
                                {isSnapshotChoice
                                    ? 'This static snapshot is frozen after capture. Its rule is not editable and members cannot be uploaded or recalculated; only the name and description can change.'
                                    : 'This static CSV list holds an explicit member list. After creating or editing details, upload a CSV of existing profile user_ids from the segment page. New uploads append members.'}
                            </p>
                        </div>
                    )}

                    {ruleBased ? (
                        <details className="rounded-md border border-border bg-card px-4 py-3 text-[12px] text-muted-foreground">
                            <summary className="cursor-pointer select-none font-medium text-foreground">
                                Advanced fields &amp; JSON
                            </summary>
                            <div className="mt-3 flex flex-col gap-2">
                                {isEdit && segment && lifecycle?.isDynamic ? (
                                    <p>
                                        mode {segment.mode} · rule_version {segment.rule_version} · freshness_slo{' '}
                                        {segment.freshness_slo ?? '—'}
                                    </p>
                                ) : (
                                    <p>Rule IR v1 JSON can be viewed here and edited through the JSON mode switch above.</p>
                                )}
                                <pre
                                    aria-label="Serialized rule definition"
                                    className="max-h-64 overflow-auto border border-border bg-surface p-3 font-mono text-[11px] text-foreground"
                                >
                                    {currentRuleText}
                                </pre>
                                {!built.ok && 'jsonError' in built && built.jsonError ? (
                                    <p className="text-destructive">{built.jsonError}</p>
                                ) : null}
                            </div>
                        </details>
                    ) : null}
                </div>

                {ruleBased ? (
                <aside className="flex min-w-0 flex-col gap-4 lg:sticky lg:top-[68px] lg:col-span-4 lg:self-start">
                    <section className="flex flex-col gap-3 rounded-md border border-border bg-card p-4">
                        <header className="flex items-center justify-between gap-2">
                            <div className="flex flex-col gap-1">
                                <h2 className="font-heading text-[15px] leading-5 font-semibold text-foreground">
                                    Preview (not saved)
                                </h2>
                                <p className="text-[12px] text-muted-foreground">
                                    {previewCopy ? previewCopy.headline : previewBusy ? 'Checking matches…' : 'Waiting for a valid rule'}
                                </p>
                            </div>
                            <button
                                type="button"
                                aria-label="Refresh audience count"
                                title="Refresh audience preview"
                                disabled={previewBusy || !built.ok}
                                onClick={() => setRefresh((value) => value + 1)}
                                className="inline-flex size-8 items-center justify-center rounded-sm border border-border bg-card text-muted-foreground hover:bg-muted hover:text-foreground disabled:opacity-50"
                            >
                                <ArrowClockwiseIcon
                                    className={cn('size-4', previewBusy && 'animate-spin')}
                                    aria-hidden="true"
                                />
                            </button>
                        </header>

                        {previewError ? (
                            <ProblemAlert error={previewError} />
                        ) : preview ? (
                            <>
                                <div className="flex items-center justify-between gap-2 border-y border-border py-3">
                                    <div>
                                        <p className="font-heading text-[24px] leading-8 font-semibold text-foreground tabular-nums">
                                            {preview.count.toLocaleString()}
                                        </p>
                                        <p className="text-[12px] text-muted-foreground tabular-nums">
                                            {previewCopy?.detail}
                                        </p>
                                    </div>
                                    <span className="rounded-sm bg-info-tint px-2 py-1 text-[11px] leading-none text-on-info-tint tabular-nums">
                                        {preview.partial_coverage
                                            ? `sample · ${(preview.profiles_evaluated ?? 0).toLocaleString()} checked`
                                            : `${(preview.profile_total ?? preview.profiles_evaluated ?? 0).toLocaleString()} checked`}
                                    </span>
                                </div>
                                {previewCopy?.note ? (
                                    <p className="border border-warning/40 bg-warning-tint px-3 py-2 text-[12px] text-on-warning-tint">
                                        {previewCopy.note}
                                    </p>
                                ) : null}
                                {preview.partial_coverage ? (
                                    <details className="text-[11px] text-muted-foreground">
                                        <summary className="cursor-pointer select-none">Sampling disclosure</summary>
                                        <p className="mt-1">
                                            Checked {preview.profiles_evaluated.toLocaleString()} active profiles
                                            in profile ID order (up to 500).{' '}
                                            {preview.count_exact
                                                ? ''
                                                : 'This count is not extrapolated to the full population.'}{' '}
                                            Save to capture full membership.
                                        </p>
                                    </details>
                                ) : null}
                                <div>
                                    <p className="mb-2 text-[12px] font-medium tracking-wider text-muted-foreground uppercase">
                                        Channel Reachability
                                    </p>
                                    <div className="grid grid-cols-3 gap-2 text-[12px]">
                                        {[
                                            ['Email', reachable.email ?? 0],
                                            ['Push', reachable.push ?? 0],
                                            ['SMS', reachable.sms ?? 0],
                                        ].map(([label, value]) => (
                                            <div
                                                key={String(label)}
                                                className="rounded-sm border border-border bg-surface p-2"
                                            >
                                                <p className="text-muted-foreground">{label}</p>
                                                <p className="font-heading text-[14px] leading-5 font-semibold text-foreground tabular-nums">
                                                    {(value as number).toLocaleString()}
                                                </p>
                                            </div>
                                        ))}
                                    </div>
                                    <p className="mt-2 text-[11px] text-muted-foreground">
                                        Reachability uses recorded consent, active suppression and contact identifiers
                                        for matched profiles only.
                                    </p>
                                </div>
                                <div className="border-t border-border pt-3">
                                    <p className="mb-2 text-[12px] font-medium tracking-wider text-muted-foreground uppercase">
                                        Sample Matching Profiles
                                    </p>
                                    {preview.sample.length === 0 ? (
                                        <p className="text-[12px] text-muted-foreground">
                                            None of the checked profiles match this rule.
                                        </p>
                                    ) : (
                                        <ul className="flex flex-col divide-y divide-border text-[12px]">
                                            {preview.sample.map((row) => (
                                                <li
                                                    key={row.user_id}
                                                    className="flex items-center justify-between gap-2 py-1.5"
                                                >
                                                    <Link
                                                        href={`/profiles/${encodeURIComponent(row.user_id)}`}
                                                        className="truncate font-medium text-foreground underline-offset-4 hover:underline"
                                                    >
                                                        {sampleName(row)}
                                                    </Link>
                                                    <span className="shrink-0 font-mono text-[11px] text-muted-foreground tabular-nums">
                                                        {sampleMeta(row)}
                                                    </span>
                                                </li>
                                            ))}
                                        </ul>
                                    )}
                                </div>
                            </>
                        ) : (
                            <p className="text-sm text-muted-foreground">
                                {previewBusy ? 'Checking a bounded sample of active profiles…' : 'Waiting for a valid rule to preview.'}
                            </p>
                        )}
                    </section>
                </aside>
                ) : null}
            </div>
            ) : null}

            <ConfirmDialog
                open={discardOpen}
                onOpenChange={setDiscardOpen}
                title="Discard unsaved segment changes?"
                description={discardDescription}
                confirmLabel="Discard Changes"
                cancelLabel="Keep Editing"
                onConfirm={() => {
                    setDiscardOpen(false);
                    leave();
                }}
            />
        </DashboardLayout>
    );
}
