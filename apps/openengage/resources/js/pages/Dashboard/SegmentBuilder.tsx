import * as React from 'react';

import { Head, Link, router } from '@inertiajs/react';
import { ArrowClockwiseIcon, ArrowLeftIcon, FloppyDiskIcon, WarningCircleIcon } from '@phosphor-icons/react';

import DashboardLayout from '../../layouts/DashboardLayout';
import { apiPatch, apiPost } from '../../lib/api';
import type { ApiErrorInfo } from '../../lib/api';
import { usePermissions } from '../../lib/session';
import { buildRule, defaultRuleDraft, parseRule, serializeDraft } from '../../lib/segmentRule/model';
import { parseJsonRule, useRuleComposer } from '../../lib/segmentRule/useRuleComposer';
import { toast } from '../../lib/toast';
import type { ErrorInfo, MemberRow, Segment, SessionInfo } from '../../lib/types';
import { ConfirmDialog } from '../../components/confirm-dialog';
import { RuleEditor } from '../../components/segments/RuleEditor';
import { Field, ProblemAlert, fieldMessage } from '../../components/forms';
import { Alert, AlertDescription, AlertTitle } from '../../components/ui/alert';
import { Badge } from '../../components/ui/badge';
import { Button } from '../../components/ui/button';
import { Input } from '../../components/ui/input';
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '../../components/ui/select';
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

export default function SegmentBuilder({ segment, error }: Props) {
    const { csrf, canManage } = usePermissions();
    const isEdit = Boolean(segment);
    const isDynamic = (segment?.kind ?? 'dynamic') === 'dynamic';
    const [name, setName] = React.useState(segment?.name ?? '');
    const [description, setDescription] = React.useState(segment?.description ?? '');
    const [kind, setKind] = React.useState<'dynamic' | 'static'>(segment?.kind === 'static' ? 'static' : 'dynamic');
    const rule = useRuleComposer(segment?.rule);
    const [errorState, setErrorState] = React.useState<ApiErrorInfo | null>(null);
    const [busy, setBusy] = React.useState(false);
    const [preview, setPreview] = React.useState<Preview | null>(null);
    const [previewBusy, setPreviewBusy] = React.useState(false);
    const [previewError, setPreviewError] = React.useState<ApiErrorInfo | null>(null);
    const [discardOpen, setDiscardOpen] = React.useState(false);

    const kindLocked = isEdit;
    const activeDynamic = kindLocked ? isDynamic : kind === 'dynamic';

    const initialRef = React.useRef({
        name: segment?.name ?? '',
        description: segment?.description ?? '',
        kind: segment?.kind === 'static' ? 'static' : 'dynamic',
        rule: initialRuleText(segment?.rule),
    });

    const currentRuleText = rule.mode === 'json' ? rule.jsonText : JSON.stringify(serializeDraft(rule.draft), null, 2);

    const dirty =
        name !== initialRef.current.name ||
        description !== initialRef.current.description ||
        kind !== initialRef.current.kind ||
        (activeDynamic && currentRuleText !== initialRef.current.rule);

    const modifiedRuleCount = React.useMemo(() => {
        if (!dirty) return 0;
        if (!activeDynamic) return 0;
        if (rule.mode === 'json') {
            return rule.jsonText !== initialRef.current.rule ? 1 : 0;
        }
        const initialParsed = parseRule(segment?.rule ?? serializeDraft(defaultRuleDraft()));
        const before = initialParsed ? serializeDraft(initialParsed) : serializeDraft(defaultRuleDraft());
        return countRuleDiff(before, serializeDraft(rule.draft));
    }, [activeDynamic, dirty, rule.draft, rule.mode, rule.jsonText, segment?.rule]);

    const discardDescription = React.useMemo(() => {
        const parts: string[] = [];
        if (modifiedRuleCount > 0) {
            parts.push(`${modifiedRuleCount} modified rule${modifiedRuleCount === 1 ? '' : 's'}`);
        }
        if (name !== initialRef.current.name) parts.push('the name');
        if (description !== initialRef.current.description) parts.push('the description');
        if (kind !== initialRef.current.kind) parts.push('the kind');
        const what = parts.length > 0 ? parts.join(' and ') : 'changes';
        return `You have unsaved changes (${what}) in ${segment?.name ?? 'this segment'} that have not been saved.`;
    }, [description, kind, modifiedRuleCount, name, segment?.name]);

    const allowLeaveRef = React.useRef(false);
    const pendingUrlRef = React.useRef<string | null>(null);

    React.useEffect(() => {
        if (!dirty) {
            return;
        }
        const handler = (event: BeforeUnloadEvent) => {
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
        if (!activeDynamic) {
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
            const outcome = buildRule(parsed.draft);
            return outcome.ok ? { ok: true as const, rule: parsed.raw } : outcome;
        }
        return buildRule(rule.draft);
    }, [activeDynamic, rule.mode, rule.jsonText, rule.draft]);

    const [refresh, setRefresh] = React.useState(0);
    React.useEffect(() => {
        setPreview(null);
        setPreviewError(null);
        setPreviewBusy(false);
        if (!activeDynamic || !built.ok) {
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
    }, [activeDynamic, built, csrf, refresh]);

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
        // Attempting the build marks the composer attempted so inline field
        // issues render under their controls (Save stays clickable).
        const outcome = activeDynamic ? rule.build() : ({ ok: true as const, rule: undefined } as const);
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
        if (activeDynamic) {
            body.rule = outcome.rule;
        }
        setBusy(true);
        const result = segment
            ? await apiPatch<Segment>(`/v1/segments/${segment.segment_id}`, body, { csrf, quiet: true })
            : await apiPost<Segment>(
                  '/v1/segments',
                  { ...body, kind: activeDynamic ? 'dynamic' : 'static' },
                  { csrf, quiet: true },
              );
        setBusy(false);
        if (result.ok && result.data) {
            toast.success(segment ? 'Segment updated. Membership will refresh.' : 'Segment created.');
            router.visit(`/segments/${result.data.segment_id}`, { preserveState: false });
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

    const profilesEvaluated = preview?.profiles_evaluated ?? 0;
    const populationTotal = preview?.profile_total ?? profilesEvaluated;
    // Partial (sampled) previews report their share of the checked sample and
    // disclose sampling; exact previews report share of the full population.
    const percentageBase = preview?.partial_coverage ? profilesEvaluated : populationTotal;
    const percentage = preview && percentageBase > 0 ? ((preview.count / percentageBase) * 100).toFixed(2) : null;
    const reachable = preview?.reachable_counts ?? {};
    const eventIssues = rule.attempted && !built.ok && 'issues' in built ? built.issues : [];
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
                        {canManage ? (
                            <>
                                <h1 id="page-heading" tabIndex={-1} className="sr-only">
                                    {name.trim() || 'New segment'}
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
                        ) : segment ? (
                            <Badge variant="secondary">{segment.kind}</Badge>
                        ) : null}
                    </div>
                    {fieldMessage(errorState, 'name') ? (
                        <p id="segment-name-error" className="text-[12px] font-medium text-on-destructive-tint">
                            {fieldMessage(errorState, 'name')}
                        </p>
                    ) : null}
                    <p className="text-[13px] leading-5 text-muted-foreground">
                        Live audience scoping evaluated against profile attributes, consent, and event streams.
                    </p>
                    <details className="mt-1 text-[12px] text-muted-foreground">
                        <summary className="cursor-pointer select-none text-foreground">Segment details</summary>
                        <div className="mt-2 grid gap-3 border border-border bg-card p-3 sm:grid-cols-2">
                            <Field label="Kind" htmlFor="segment-kind" error={fieldMessage(errorState, 'kind')}>
                                <Select id="segment-kind" value={kindLocked ? (isDynamic ? 'dynamic' : 'static') : kind} onValueChange={(value) =>
                                        setKind(value === 'static' ? 'static' : 'dynamic')
                                    } disabled={kindLocked || !canManage}
                                    items={{
                                        "dynamic": "dynamic (rule-based)",
                                        "static": "static (member list)",
                                    }}>
                                    <SelectTrigger className="h-8 w-full">
                                        <SelectValue />
                                    </SelectTrigger>
                                    <SelectContent>
                                        <SelectItem value="dynamic">dynamic (rule-based)</SelectItem>
                                        <SelectItem value="static">static (member list)</SelectItem>
                                    </SelectContent>
                                </Select>
                            </Field>
                            <Field
                                label="Description (optional)"
                                htmlFor="segment-description"
                                error={fieldMessage(errorState, 'description')}
                                className="sm:col-span-2"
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
                            {isEdit && segment ? (
                                <p className="text-[11px] text-muted-foreground sm:col-span-2">
                                    rule_version {segment.rule_version} · edited <Ts value={segment.updated_at} /> ·
                                    evaluated <Ts value={segment.evaluated_at} />
                                </p>
                            ) : null}
                        </div>
                    </details>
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
                        Discard
                    </Button>
                    <Button
                        type="button"
                        size="sm"
                        className="h-8"
                        onClick={() => void save()}
                        disabled={busy || !canManage}
                    >
                        <FloppyDiskIcon data-icon="inline-start" aria-hidden="true" />
                        {busy ? 'Saving…' : 'Save Segment'}
                    </Button>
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
                    <AlertDescription>Saving segments requires the admin scope.</AlertDescription>
                </Alert>
            ) : null}

            <ProblemAlert error={alertError} />

            <div className="mt-4 grid grid-cols-1 items-start gap-4 lg:grid-cols-12">
                <div className="flex min-w-0 flex-col gap-4 lg:col-span-8">
                    {activeDynamic ? (
                        <>
                            <RuleEditor composer={rule} disabled={busy || !canManage} />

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
                                Static segments hold an explicit member list. Upload a CSV after creating the segment.
                            </p>
                        </div>
                    )}

                    <details className="rounded-md border border-border bg-card px-4 py-3 text-[12px] text-muted-foreground">
                        <summary className="cursor-pointer select-none font-medium text-foreground">
                            Advanced fields &amp; JSON
                        </summary>
                        <div className="mt-3 flex flex-col gap-2">
                            {isEdit && segment ? (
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
                </div>

                <aside className="flex min-w-0 flex-col gap-4 lg:sticky lg:top-[68px] lg:col-span-4 lg:self-start">
                    <section className="flex flex-col gap-3 rounded-md border border-border bg-card p-4">
                        <header className="flex items-center justify-between gap-2">
                            <div className="flex flex-col gap-1">
                                <h2 className="font-heading text-[15px] leading-5 font-semibold text-foreground">
                                    Audience Preview
                                </h2>
                                <p className="text-[12px] text-muted-foreground">Estimated live match</p>
                            </div>
                            {activeDynamic ? (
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
                            ) : null}
                        </header>

                        {!activeDynamic ? (
                            <p className="text-sm text-muted-foreground">
                                {segment
                                    ? 'See the member list on the segment detail page.'
                                    : 'Save this segment to upload members.'}
                            </p>
                        ) : previewError ? (
                            <ProblemAlert error={previewError} />
                        ) : preview ? (
                            <>
                                <div className="flex items-center justify-between gap-2 border-y border-border py-3">
                                    <div>
                                        <p className="font-heading text-[24px] leading-8 font-semibold text-foreground tabular-nums">
                                            {preview.count.toLocaleString()}
                                        </p>
                                        <p className="text-[12px] text-muted-foreground tabular-nums">
                                            {preview.partial_coverage
                                                ? `${percentage ?? '—'}% of ${preview.profiles_evaluated.toLocaleString()} checked profiles (sample of ${(
                                                      preview.profile_total ?? preview.profiles_evaluated
                                                  ).toLocaleString()} total)`
                                                : `${percentage ?? '—'}% of ${populationTotal.toLocaleString()} profiles`}
                                        </p>
                                    </div>
                                    <span className="rounded-sm bg-success-tint px-2 py-1 text-[12px] leading-none text-on-success-tint tabular-nums">
                                        {preview.duration_ms != null ? `~${preview.duration_ms}ms query` : 'measured'}
                                    </span>
                                </div>
                                {preview.partial_coverage ? (
                                    <details className="text-[11px] text-muted-foreground">
                                        <summary className="cursor-pointer select-none">Sampling disclosure</summary>
                                        <p className="mt-1">
                                            Checked {preview.profiles_evaluated.toLocaleString()} active profiles
                                            (sample capped at 500).{' '}
                                            {preview.count_exact
                                                ? ''
                                                : 'This count is not extrapolated to the full population.'}{' '}
                                            Save and reconcile to calculate exact full membership.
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
                                {previewBusy ? 'Evaluating draft rule…' : 'Waiting for a valid rule to preview.'}
                            </p>
                        )}
                    </section>
                </aside>
            </div>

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
