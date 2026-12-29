import * as React from 'react';

import { Head, Link, router } from '@inertiajs/react';
import {
    FloppyDiskIcon,
    PaperPlaneTiltIcon,
    PencilSimpleIcon,
    PlayIcon,
    PlusIcon,
    ShieldCheckIcon,
    SquareIcon,
    XIcon,
} from '@phosphor-icons/react';
import { toast } from '../../lib/toast';

import DashboardLayout from '../../layouts/DashboardLayout';
import { apiGet, apiPost, apiPut } from '../../lib/api';
import type { ApiErrorInfo } from '../../lib/api';
import { usePermissions } from '../../lib/session';
import { buildJourneyGraph, insertNodeEdges, nodeTypeLabel, requiredEdgeLabels } from '../../lib/journeyGraph';
import { cn } from '../../lib/utils';
import type { ErrorInfo, Journey, JourneyRun, PageList, SessionInfo } from '../../lib/types';
import { JourneyCanvas } from '../../components/journeys/JourneyCanvas';
import { ConfirmDialog } from '../../components/confirm-dialog';
import { Badge } from '../../components/ui/badge';
import { Button } from '../../components/ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../../components/ui/card';
import {
    Dialog,
    DialogContent,
    DialogDescription,
    DialogFooter,
    DialogHeader,
    DialogTitle,
} from '../../components/ui/dialog';
import { Input } from '../../components/ui/input';
import { Label } from '../../components/ui/label';
import { Sheet, SheetContent, SheetDescription, SheetHeader, SheetTitle } from '../../components/ui/sheet';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table';
import { Field, JsonEditor, ProblemAlert, fieldMessage, parseJsonText } from '../../components/forms';
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '../../components/ui/select';
import { Checkbox } from '../../components/ui/checkbox';
import { Field as FieldRoot, FieldLabel } from '../../components/ui/field';
import {
    DefinitionList,
    EmptyState,
    ErrorState,
    JsonView,
    NextPage,
    PageHeader,
    ShortId,
    StatusBadge,
    Ts,
    asArray,
    asObject,
    str,
} from '../../components/shared';

interface Props {
    journey?: Journey;
    runs?: PageList<JourneyRun>;
    filters?: { status?: string | null; user_id?: string | null };
    metrics?: JourneyMetric[];
    templates?: JourneyTemplateOption[];
    error?: ErrorInfo;
    session?: SessionInfo;
}

interface ValidationProblem {
    field?: string;
    path?: string;
    code?: string;
    message?: string;
}

interface ValidationResult {
    valid?: boolean;
    version?: number;
    errors?: ValidationProblem[];
    warnings?: ValidationProblem[];
}

interface JourneyMetric {
    version: number;
    cumulative: {
        entered: number;
        completed: number;
        exited: number;
        cancelled: number;
        failed: number;
        goals: number;
    };
    live: {
        running: number;
        waiting: number;
        waiting_by_node: Record<string, number>;
    };
    goals_by_node: Record<string, number>;
    sends_by_node?: Record<string, { entered: number; converted: number }>;
    branches: Array<{ node_id: string; decision: string; count: number }>;
}

interface JourneyDraft {
    name: string;
    description: string | null;
    reentry_policy: string;
    trigger: Record<string, unknown>;
    entry_conditions: unknown;
    exit_conditions: unknown;
    goals: unknown;
    entry_node_id: string | null;
    nodes: unknown;
    edges: unknown;
}

const USER_ID_RE = /^usr_[0-9a-f]{32}$/;
const TRIGGER_NODE_ID = '__trigger';

function draftFromJourney(journey?: Journey | null): JourneyDraft {
    return {
        name: journey?.name ?? '',
        description: journey?.description ?? null,
        reentry_policy: journey?.reentry_policy ?? 'never',
        trigger: asObject(journey?.trigger ?? { type: 'api' }),
        entry_conditions: journey?.entry_conditions ?? null,
        exit_conditions: journey?.exit_conditions ?? [],
        goals: journey?.goals ?? [],
        entry_node_id: journey?.entry_node_id ?? null,
        nodes: journey?.nodes ?? [],
        edges: journey?.edges ?? [],
    };
}

function definitionTextFromDraft(draft: JourneyDraft): string {
    return JSON.stringify(
        {
            trigger: draft.trigger,
            entry_conditions: draft.entry_conditions,
            exit_conditions: draft.exit_conditions,
            goals: draft.goals,
            entry_node_id: draft.entry_node_id,
            nodes: draft.nodes,
            edges: draft.edges,
        },
        null,
        2,
    );
}

interface JourneyTemplateOption {
    template_id: string;
    name: string;
    channel: string;
    version: number;
    status: string;
    default_locale: string;
    locales: string[];
}

interface ConnectorFlowOption {
    flow_id: string;
    name?: string;
    provider?: string;
    status?: string;
    kind?: string;
}

const CONDITION_OPS = ['eq', 'neq', 'gt', 'gte', 'lt', 'lte', 'in', 'exists', 'contains'] as const;

function conditionFromRule(rule: unknown): { attribute: string; op: string; value: string; representable: boolean } {
    const empty = { attribute: 'plan', op: 'eq', value: '', representable: true };
    const obj = asObject(rule);
    if (Object.keys(obj).length === 0) return empty;
    let child: Record<string, unknown> | null = null;
    if (obj.type === 'attribute') {
        child = obj;
    } else if (
        (obj.type === 'group' || obj.type === 'and' || obj.type === 'or') &&
        Array.isArray(obj.children) &&
        obj.children.length === 1 &&
        isRecordNode(obj.children[0]) &&
        obj.children[0].type === 'attribute'
    ) {
        child = obj.children[0] as Record<string, unknown>;
    }
    if (!child) return { ...empty, representable: false };
    const rawValue = child.value;
    const value = Array.isArray(rawValue)
        ? rawValue
              .map((v) => (typeof v === 'string' || typeof v === 'number' ? String(v) : JSON.stringify(v)))
              .join(', ')
        : typeof rawValue === 'string' || typeof rawValue === 'number' || typeof rawValue === 'boolean'
          ? String(rawValue)
          : '';
    return {
        attribute: typeof child.attribute === 'string' ? child.attribute : 'plan',
        op: typeof child.op === 'string' ? child.op : 'eq',
        value,
        representable: true,
    };
}

function isRecordNode(value: unknown): value is Record<string, unknown> {
    return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function buildConditionRule(attribute: string, op: string, value: string): unknown {
    const child: Record<string, unknown> = { type: 'attribute', attribute: attribute.trim(), op };
    if (op === 'in') {
        child.value = value
            .split(',')
            .map((part) => part.trim())
            .filter(Boolean);
    } else if (op !== 'exists') {
        const trimmed = value.trim();
        if (/^-?\d+(\.\d+)?$/.test(trimmed)) child.value = Number(trimmed);
        else if (trimmed === 'true') child.value = true;
        else if (trimmed === 'false') child.value = false;
        else child.value = value;
    }
    return { type: 'and', children: [child] };
}

function kvTextFrom(value: unknown): string {
    return Object.entries(asObject(value))
        .map(([key, entry]) => `${key}=${typeof entry === 'string' ? entry : JSON.stringify(entry)}`)
        .join('\n');
}

function parseKvLines(text: string): { ok: true; value: Record<string, unknown> } | { ok: false; error: string } {
    const out: Record<string, unknown> = {};
    const lines = text.split('\n');
    for (let index = 0; index < lines.length; index += 1) {
        const line = lines[index].trim();
        if (!line) continue;
        const eq = line.indexOf('=');
        if (eq < 1) return { ok: false, error: `Line ${index + 1} must look like key=value.` };
        const key = line.slice(0, eq).trim();
        const raw = line.slice(eq + 1).trim();
        let parsed: unknown = raw;
        if (/^[[{"]/.test(raw) || /^-?\d+(\.\d+)?$/.test(raw) || ['true', 'false', 'null'].includes(raw)) {
            try {
                parsed = JSON.parse(raw);
            } catch {
                parsed = raw;
            }
        }
        out[key] = parsed;
    }
    return { ok: true, value: out };
}

const SEND_CHANNELS: Record<string, string> = {
    send_email: 'email',
    send_sms: 'sms',
    send_push: 'push',
    send_in_app: 'in_app',
};

function NodeDraftFields({
    node,
    disabled,
    onPatch,
    templates = [],
}: {
    node: Record<string, unknown>;
    disabled: boolean;
    onPatch: (patch: Record<string, unknown>) => void;
    templates?: JourneyTemplateOption[];
}) {
    const type = str(node.type) ?? '';
    const isSend = type in SEND_CHANNELS;
    const channelTemplates = isSend ? templates.filter((t) => t.channel === SEND_CHANNELS[type]) : [];
    const selectedTemplate = templates.find((t) => t.template_id === str(node.template_id));
    const localeOptions = Array.from(
        new Set(
            [
                selectedTemplate?.default_locale,
                ...(selectedTemplate?.locales ?? []),
                str(node.locale),
                str(node.fallback_locale),
            ].filter((value): value is string => Boolean(value)),
        ),
    );

    const initialCondition = React.useMemo(() => conditionFromRule(node.rule), []); // eslint-disable-line react-hooks/exhaustive-deps
    const [condition, setCondition] = React.useState(initialCondition);
    const lastRuleRef = React.useRef(JSON.stringify(node.rule ?? {}));
    const patchCondition = (next: { attribute: string; op: string; value: string }) => {
        setCondition({ ...next, representable: condition.representable });
        const rule = buildConditionRule(next.attribute, next.op, next.value);
        lastRuleRef.current = JSON.stringify(rule);
        onPatch({ rule });
    };
    const ruleText = JSON.stringify(node.rule ?? {});
    React.useEffect(() => {
        if (ruleText !== lastRuleRef.current) {
            lastRuleRef.current = ruleText;
            setCondition(conditionFromRule(node.rule));
            setRawJsonText(JSON.stringify(node.rule ?? {}, null, 2));
            setRawJsonError(null);
        }
        // eslint-disable-next-line react-hooks/exhaustive-deps
    }, [ruleText]);

    const kvKey = type === 'webhook' ? 'payload' : type === 'update_attribute' ? 'attributes' : null;
    const [kvText, setKvText] = React.useState(() => (kvKey ? kvTextFrom(node[kvKey]) : ''));
    const [kvError, setKvError] = React.useState<string | null>(null);
    const lastKvRef = React.useRef(kvKey ? kvTextFrom(node[kvKey]) : '');
    const kvValueText = kvKey ? kvTextFrom(node[kvKey]) : '';
    React.useEffect(() => {
        if (kvKey && kvValueText !== lastKvRef.current) {
            lastKvRef.current = kvValueText;
            setKvText(kvValueText);
            setKvError(null);
        }
        // eslint-disable-next-line react-hooks/exhaustive-deps
    }, [kvValueText]);
    const patchKv = (text: string) => {
        setKvText(text);
        if (!kvKey) return;
        const parsed = parseKvLines(text);
        if (!parsed.ok) {
            setKvError(parsed.error);
            return;
        }
        setKvError(null);
        lastKvRef.current = kvTextFrom(parsed.value);
        onPatch({ [kvKey]: parsed.value });
    };

    const [audienceFlows, setAudienceFlows] = React.useState<ConnectorFlowOption[]>([]);
    const [audienceFlowsLoading, setAudienceFlowsLoading] = React.useState(false);
    React.useEffect(() => {
        if (type !== 'partner_sync') return;
        let ignore = false;
        setAudienceFlowsLoading(true);
        void apiGet<{ data?: ConnectorFlowOption[] }>('/v1/connectors/flows', { quiet: true })
            .then((res) => {
                if (ignore) return;
                const flows = (res.data?.data ?? [])
                    .filter((flow) => flow.kind === 'audience_sync' && typeof flow.flow_id === 'string')
                    .map((flow) => ({
                        flow_id: String(flow.flow_id),
                        name: typeof flow.name === 'string' ? flow.name : undefined,
                        provider: typeof flow.provider === 'string' ? flow.provider : undefined,
                        status: typeof flow.status === 'string' ? flow.status : undefined,
                        kind: flow.kind,
                    }));
                setAudienceFlows(flows);
                setAudienceFlowsLoading(false);
            })
            .catch(() => {
                if (!ignore) {
                    setAudienceFlows([]);
                    setAudienceFlowsLoading(false);
                }
            });
        return () => {
            ignore = true;
        };
    }, [type]);

    const [rawJsonText, setRawJsonText] = React.useState(() => JSON.stringify(node.rule ?? {}, null, 2));
    const [rawJsonError, setRawJsonError] = React.useState<string | null>(null);
    const applyRawJson = (text: string) => {
        setRawJsonText(text);
        const parsed = parseJsonText(text);
        if (!parsed.ok) {
            setRawJsonError(parsed.error);
            return;
        }
        setRawJsonError(null);
        lastRuleRef.current = JSON.stringify(parsed.value);
        onPatch({ rule: parsed.value });
    };

    const textField = (key: string, label: string, placeholder = '') => (
        <Field label={label} htmlFor={`node-${String(node.id)}-${key}`}>
            <Input
                id={`node-${String(node.id)}-${key}`}
                value={typeof node[key] === 'string' ? String(node[key]) : ''}
                onChange={(event) => onPatch({ [key]: event.target.value })}
                placeholder={placeholder}
                disabled={disabled}
                className="font-mono text-xs"
            />
        </Field>
    );

    const variants = Array.isArray(node.variants) ? node.variants.filter(isRecordNode) : [];
    const variantSum = variants.reduce((sum, v) => sum + (typeof v.weight === 'number' ? v.weight : 0), 0);
    const hasControl = variants.some((v) => v.key === 'control');
    const patchVariants = (next: Array<Record<string, unknown>>) => onPatch({ variants: next });

    return (
        <div className="flex flex-col gap-3">
            <Field label="Node name" htmlFor={`node-${String(node.id)}-name`}>
                <Input
                    id={`node-${String(node.id)}-name`}
                    value={typeof node.name === 'string' ? node.name : ''}
                    onChange={(event) => onPatch({ name: event.target.value })}
                    disabled={disabled}
                />
            </Field>
            {type === 'wait_duration' ? textField('duration', 'Duration (ISO-8601)', 'PT2H or P1D') : null}
            {type === 'wait_until_event' ? (
                <>
                    {textField('event', 'Wait for event', 'order_completed')}
                    {textField('timeout', 'Timeout (optional ISO-8601)', 'P1D')}
                </>
            ) : null}
            {type === 'wait_duration' || type === 'wait_until_event'
                ? (() => {
                      const quiet = asObject(node.quiet_hours);
                      const patchQuiet = (key: string, value: string) =>
                          onPatch({ quiet_hours: { ...quiet, [key]: value } });
                      return (
                          <div className="flex flex-col gap-2 border border-border p-3">
                              <div className="flex items-center justify-between gap-2">
                                  <span className="text-[12px] font-medium">Quiet hours (this wait)</span>
                                  {Object.keys(quiet).length > 0 ? (
                                      <button
                                          type="button"
                                          className="text-[12px] text-muted-foreground hover:text-destructive"
                                          disabled={disabled}
                                          onClick={() => onPatch({ quiet_hours: undefined })}
                                      >
                                          Remove
                                      </button>
                                  ) : null}
                              </div>
                              <div className="grid grid-cols-3 gap-2">
                                  <Field label="Start (HH:MM)" htmlFor={`node-${String(node.id)}-quiet-start`}>
                                      <Input
                                          id={`node-${String(node.id)}-quiet-start`}
                                          value={typeof quiet.start === 'string' ? quiet.start : ''}
                                          onChange={(event) => patchQuiet('start', event.target.value)}
                                          placeholder="22:00"
                                          disabled={disabled}
                                          className="font-mono text-xs"
                                      />
                                  </Field>
                                  <Field label="End (HH:MM)" htmlFor={`node-${String(node.id)}-quiet-end`}>
                                      <Input
                                          id={`node-${String(node.id)}-quiet-end`}
                                          value={typeof quiet.end === 'string' ? quiet.end : ''}
                                          onChange={(event) => patchQuiet('end', event.target.value)}
                                          placeholder="08:00"
                                          disabled={disabled}
                                          className="font-mono text-xs"
                                      />
                                  </Field>
                                  <Field label="Timezone" htmlFor={`node-${String(node.id)}-quiet-tz`}>
                                      <Input
                                          id={`node-${String(node.id)}-quiet-tz`}
                                          value={typeof quiet.timezone === 'string' ? quiet.timezone : ''}
                                          onChange={(event) => patchQuiet('timezone', event.target.value)}
                                          placeholder="profile"
                                          disabled={disabled}
                                          className="font-mono text-xs"
                                      />
                                  </Field>
                              </div>
                              <p className="text-[11px] text-muted-foreground">
                                  Overrides trigger quiet hours for this wait. Timezone “profile” uses each profile’s
                                  timezone (UTC when unset); waits resume at the next allowed local time.
                              </p>
                          </div>
                      );
                  })()
                : null}
            {isSend ? (
                <>
                    <Field label="Template" htmlFor={`node-${String(node.id)}-template_id`}>
                        <Select id={`node-${String(node.id)}-template_id`} value={str(node.template_id) ?? ''} onValueChange={(value) => {
                                const templateId = value;
                                const chosen = templates.find((t) => t.template_id === templateId);
                                onPatch({
                                    template_id: templateId,
                                    ...(chosen
                                        ? { locale: chosen.default_locale, fallback_locale: chosen.default_locale }
                                        : {}),
                                });
                            }} disabled={disabled}
                            items={{
                                "": 'Not assigned',
                                ...Object.fromEntries(channelTemplates.map((template) => [template.template_id, `${template.name} (v${template.version}) · ${template.default_locale}`])),
                                ...(str(node.template_id) && !selectedTemplate
                                    ? { [str(node.template_id) as string]: `Current template ${str(node.template_id)}` }
                                    : {}),
                            }}>
                            <SelectTrigger className="w-full">
                                <SelectValue />
                            </SelectTrigger>
                            <SelectContent>
                                <SelectItem value="">Not assigned</SelectItem>
                                {channelTemplates.map((template) => (
                                    <SelectItem key={template.template_id} value={template.template_id}>
                                        {template.name} (v{template.version}) · {template.default_locale}
                                    </SelectItem>
                                ))}
                                {str(node.template_id) && !selectedTemplate ? (
                                    <SelectItem value={str(node.template_id) ?? undefined}>
                                        Current template {str(node.template_id)}
                                    </SelectItem>
                                ) : null}
                            </SelectContent>
                        </Select>
                    </Field>
                    {channelTemplates.length === 0 ? (
                        <p className="text-[11px] text-muted-foreground">
                            No {SEND_CHANNELS[type]} templates exist yet. Create one under Sends first; validation
                            blocks publishing until a matching template is assigned.
                        </p>
                    ) : null}
                    <div className="grid grid-cols-2 gap-2">
                        <Field label="Locale" htmlFor={`node-${String(node.id)}-locale`}>
                            <Select id={`node-${String(node.id)}-locale`} value={str(node.locale) ?? ''} onValueChange={(value) => onPatch({ locale: value })} disabled={disabled}
                                items={{ "": 'Profile locale' }}>
                                <SelectTrigger className="w-full">
                                    <SelectValue />
                                </SelectTrigger>
                                <SelectContent>
                                    <SelectItem value="">Profile locale</SelectItem>
                                    {localeOptions.map((locale) => (
                                        <SelectItem key={locale} value={locale}>
                                            {locale}
                                        </SelectItem>
                                    ))}
                                </SelectContent>
                            </Select>
                        </Field>
                        <Field label="Fallback locale" htmlFor={`node-${String(node.id)}-fallback_locale`}>
                            <Select id={`node-${String(node.id)}-fallback_locale`} value={str(node.fallback_locale) ?? ''} onValueChange={(value) => onPatch({ fallback_locale: value })} disabled={disabled}
                                items={{ "": 'None' }}>
                                <SelectTrigger className="w-full">
                                    <SelectValue />
                                </SelectTrigger>
                                <SelectContent>
                                    <SelectItem value="">None</SelectItem>
                                    {localeOptions.map((locale) => (
                                        <SelectItem key={locale} value={locale}>
                                            {locale}
                                        </SelectItem>
                                    ))}
                                </SelectContent>
                            </Select>
                        </Field>
                    </div>
                    <p className="text-[11px] text-muted-foreground">
                        Missing translations fall back to the fallback locale; validation reports missing fallback
                        locales before activation.
                    </p>
                </>
            ) : null}
            {type === 'condition' ? (
                initialCondition.representable ? (
                    <div className="flex flex-col gap-2">
                        <Field label="Attribute" htmlFor={`node-${String(node.id)}-cond-attribute`}>
                            <Input
                                id={`node-${String(node.id)}-cond-attribute`}
                                value={condition.attribute}
                                onChange={(event) => patchCondition({ ...condition, attribute: event.target.value })}
                                disabled={disabled}
                                placeholder="plan"
                                className="font-mono text-xs"
                            />
                        </Field>
                        <div className="grid grid-cols-2 gap-2">
                            <Field label="Operator" htmlFor={`node-${String(node.id)}-cond-op`}>
                                <Select id={`node-${String(node.id)}-cond-op`} value={condition.op} onValueChange={(value) => patchCondition({ ...condition, op: value ?? '' })} disabled={disabled}>
                                    <SelectTrigger className="w-full">
                                        <SelectValue />
                                    </SelectTrigger>
                                    <SelectContent>
                                        {CONDITION_OPS.map((op) => (
                                            <SelectItem key={op} value={op}>
                                                {op}
                                            </SelectItem>
                                        ))}
                                    </SelectContent>
                                </Select>
                            </Field>
                            {condition.op !== 'exists' ? (
                                <Field label="Value" htmlFor={`node-${String(node.id)}-cond-value`}>
                                    <Input
                                        id={`node-${String(node.id)}-cond-value`}
                                        value={condition.value}
                                        onChange={(event) =>
                                            patchCondition({ ...condition, value: event.target.value })
                                        }
                                        disabled={disabled}
                                        placeholder="Enterprise"
                                        className="font-mono text-xs"
                                    />
                                </Field>
                            ) : null}
                        </div>
                        <p className="text-[11px] text-muted-foreground">
                            True and False paths both need connections below. Comma-separate values for “in”.
                        </p>
                    </div>
                ) : (
                    <details className="text-[12px] text-muted-foreground">
                        <summary className="cursor-pointer select-none font-medium text-foreground">
                            Advanced condition rule (JSON)
                        </summary>
                        <p className="mt-1">
                            This rule uses shapes outside the simple attribute editor. It is saved as written and
                            validated by the server.
                        </p>
                        <JsonEditor
                            id={`node-${String(node.id)}-rule`}
                            value={rawJsonText}
                            onChange={applyRawJson}
                            rows={6}
                            error={rawJsonError}
                        />
                    </details>
                )
            ) : null}
            {type === 'ab_split' ? (
                <div className="flex flex-col gap-2">
                    <Label className="text-[12px]">Variants (weights sum to 100, one control)</Label>
                    {variants.map((variant, index) => (
                        <div key={index} className="flex items-center gap-2">
                            <Input
                                aria-label={`Variant ${index + 1} key`}
                                value={typeof variant.key === 'string' ? variant.key : ''}
                                onChange={(event) =>
                                    patchVariants(
                                        variants.map((v, i) => (i === index ? { ...v, key: event.target.value } : v)),
                                    )
                                }
                                disabled={disabled}
                                placeholder="control"
                                className="w-28 font-mono text-xs"
                            />
                            <Input
                                aria-label={`Variant ${index + 1} weight`}
                                type="number"
                                min={1}
                                max={99}
                                value={typeof variant.weight === 'number' ? String(variant.weight) : ''}
                                onChange={(event) =>
                                    patchVariants(
                                        variants.map((v, i) =>
                                            i === index ? { ...v, weight: Number(event.target.value) } : v,
                                        ),
                                    )
                                }
                                disabled={disabled}
                                className="w-20 tabular-nums"
                            />
                            <span className="text-[11px] text-muted-foreground">%</span>
                            <button
                                type="button"
                                aria-label={`Remove variant ${index + 1}`}
                                disabled={disabled || variants.length <= 2}
                                onClick={() => patchVariants(variants.filter((_, i) => i !== index))}
                                className="text-muted-foreground hover:text-destructive disabled:opacity-40"
                            >
                                <XIcon className="size-3.5" aria-hidden="true" />
                            </button>
                        </div>
                    ))}
                    <div className="flex items-center justify-between gap-2">
                        <p className="text-[11px] text-muted-foreground tabular-nums">
                            Sum {variantSum}% · {hasControl ? 'control present' : 'missing control variant'}
                        </p>
                        <Button
                            type="button"
                            variant="outline"
                            size="xs"
                            disabled={disabled || variants.length >= 4}
                            onClick={() =>
                                patchVariants([...variants, { key: `variant_${variants.length + 1}`, weight: 10 }])
                            }
                        >
                            <PlusIcon data-icon="inline-start" aria-hidden="true" /> Variant
                        </Button>
                    </div>
                </div>
            ) : null}
            {type === 'webhook' ? textField('destination_id', 'Destination id', 'UUID') : null}
            {type === 'partner_sync' ? (
                <>
                    <Field label="Audience sync flow" htmlFor={`node-${String(node.id)}-flow_id`}>
                        <Select
                            id={`node-${String(node.id)}-flow_id`}
                            value={str(node.flow_id) ?? ''}
                            onValueChange={(value) => onPatch({ flow_id: value ?? '' })}
                            disabled={disabled}
                            items={{
                                '': 'Select audience sync flow…',
                                ...Object.fromEntries(
                                    audienceFlows.map((flow) => [
                                        flow.flow_id,
                                        `${flow.name ?? flow.flow_id} (${flow.provider ?? '—'}) — ${flow.status ?? '—'}`,
                                    ]),
                                ),
                                ...(str(node.flow_id) && !audienceFlows.some((flow) => flow.flow_id === str(node.flow_id))
                                    ? { [str(node.flow_id) as string]: `Current flow ${str(node.flow_id)}` }
                                    : {}),
                            }}
                        >
                            <SelectTrigger className="w-full">
                                <SelectValue />
                            </SelectTrigger>
                            <SelectContent>
                                <SelectItem value="">Select audience sync flow…</SelectItem>
                                {audienceFlows.map((flow) => (
                                    <SelectItem key={flow.flow_id} value={flow.flow_id}>
                                        {flow.name ?? flow.flow_id} ({flow.provider ?? '—'}) — {flow.status ?? '—'}
                                    </SelectItem>
                                ))}
                                {str(node.flow_id) && !audienceFlows.some((flow) => flow.flow_id === str(node.flow_id)) ? (
                                    <SelectItem value={str(node.flow_id) ?? undefined}>
                                        Current flow {str(node.flow_id)}
                                    </SelectItem>
                                ) : null}
                            </SelectContent>
                        </Select>
                    </Field>
                    {audienceFlowsLoading ? (
                        <p className="text-[11px] text-muted-foreground">Loading audience sync flows…</p>
                    ) : audienceFlows.length === 0 ? (
                        <p className="text-[11px] text-muted-foreground">
                            No audience sync flows loaded.{' '}
                            <Link href="/integrations?tab=flows">Create an audience sync flow in Integrations</Link>
                        </p>
                    ) : null}
                    <div className="grid grid-cols-2 gap-2">
                        <Field label="Membership action" htmlFor={`node-${String(node.id)}-op`}>
                            <Select
                                id={`node-${String(node.id)}-op`}
                                value={str(node.op) === 'remove' ? 'remove' : 'add'}
                                onValueChange={(value) => onPatch({ op: value ?? 'add' })}
                                disabled={disabled}
                                items={{ add: 'Add user to audience', remove: 'Remove user from audience' }}
                            >
                                <SelectTrigger className="w-full">
                                    <SelectValue />
                                </SelectTrigger>
                                <SelectContent>
                                    <SelectItem value="add">Add user to audience</SelectItem>
                                    <SelectItem value="remove">Remove user from audience</SelectItem>
                                </SelectContent>
                            </Select>
                        </Field>
                        <Field label="If flow is inactive or missing" htmlFor={`node-${String(node.id)}-on_error`}>
                            <Select
                                id={`node-${String(node.id)}-on_error`}
                                value={str(node.on_error) === 'fail' ? 'fail' : 'continue'}
                                onValueChange={(value) => onPatch({ on_error: value ?? 'continue' })}
                                disabled={disabled}
                                items={{
                                    continue: 'Skip sync and continue journey',
                                    fail: 'Fail journey run at this step',
                                }}
                            >
                                <SelectTrigger className="w-full">
                                    <SelectValue />
                                </SelectTrigger>
                                <SelectContent>
                                    <SelectItem value="continue">Skip sync and continue journey</SelectItem>
                                    <SelectItem value="fail">Fail journey run at this step</SelectItem>
                                </SelectContent>
                            </Select>
                        </Field>
                    </div>
                    <p className="text-[11px] text-muted-foreground">
                        Adds or removes the user in the selected third-party audience flow using its tested target
                        mapping. Dispatch is queued asynchronously via a PostgreSQL job; inactive or untested flows
                        are recorded as skipped (or fail the run when selected). Check Sync Runs for provider
                        confirmation.
                    </p>
                </>
            ) : null}
            {kvKey ? (
                <div className="flex flex-col gap-1">
                    <Label htmlFor={`node-${String(node.id)}-${kvKey}-kv`}>
                        {type === 'webhook'
                            ? 'Payload fields (key=value per line)'
                            : 'Attributes to set (key=value per line)'}
                    </Label>
                    <textarea
                        id={`node-${String(node.id)}-${kvKey}-kv`}
                        value={kvText}
                        onChange={(event) => patchKv(event.target.value)}
                        disabled={disabled}
                        rows={4}
                        spellCheck={false}
                        className="w-full border border-border bg-surface p-2 font-mono text-xs text-foreground"
                        placeholder={'plan=Enterprise\ntier=eu'}
                    />
                    {kvError ? (
                        <p role="alert" className="text-[11px] text-destructive">
                            {kvError}
                        </p>
                    ) : null}
                </div>
            ) : null}
            {type === 'goal' ? textField('goal', 'Goal name', 'purchase') : null}
            {type === 'end' ? (
                <Field label="Outcome" htmlFor={`node-${String(node.id)}-outcome`}>
                    <Select id={`node-${String(node.id)}-outcome`} value={str(node.outcome) === 'exited' ? 'exited' : 'completed'} onValueChange={(value) => onPatch({ outcome: value })} disabled={disabled}>
                        <SelectTrigger>
                            <SelectValue />
                        </SelectTrigger>
                        <SelectContent>
                            <SelectItem value="completed">completed</SelectItem>
                            <SelectItem value="exited">exited</SelectItem>
                        </SelectContent>
                    </Select>
                </Field>
            ) : null}
        </div>
    );
}

function waitingText(run: JourneyRun): string | null {
    const waiting = asObject(run.waiting_on);
    if (Object.keys(waiting).length === 0) {
        return null;
    }
    const eventType = str(waiting.event_type);
    const dueAt = str(waiting.due_at);
    if (eventType) {
        return `Waiting for ${eventType}${dueAt ? ` (due ${dueAt})` : ''}`;
    }
    if (dueAt) {
        return `Waiting until ${dueAt}`;
    }
    return 'Waiting';
}

export default function JourneyDetail({
    journey: journeyProp,
    runs,
    filters,
    metrics = [],
    templates = [],
    error,
}: Props) {
    const { csrf, canManage } = usePermissions();
    const [savedJourney, setSavedJourney] = React.useState<Journey | null>(null);
    const journey =
        savedJourney &&
        journeyProp &&
        savedJourney.journey_id === journeyProp.journey_id &&
        savedJourney.version >= journeyProp.version
            ? savedJourney
            : journeyProp;
    const [draft, setDraft] = React.useState<JourneyDraft>(() => draftFromJourney(journey));
    const [editOpen, setEditOpen] = React.useState(false);
    const [discardOpen, setDiscardOpen] = React.useState(false);
    const allowLeaveRef = React.useRef(false);
    const pendingUrlRef = React.useRef<string | null>(null);
    const [editName, setEditName] = React.useState('');
    const [editDescription, setEditDescription] = React.useState('');
    const [editReentry, setEditReentry] = React.useState('never');
    const [editDefText, setEditDefText] = React.useState('');
    const [editDefError, setEditDefError] = React.useState<string | null>(null);
    const [editError, setEditError] = React.useState<ApiErrorInfo | null>(null);
    const [saveBusy, setSaveBusy] = React.useState(false);
    const [validation, setValidation] = React.useState<ValidationResult | null>(null);
    const [validationVersion, setValidationVersion] = React.useState<number | null>(null);
    const [validationSnapshot, setValidationSnapshot] = React.useState<string>('');
    const [validateBusy, setValidateBusy] = React.useState(false);
    const [inspectorOpen, setInspectorOpen] = React.useState(false);
    const [inlineInspector, setInlineInspector] = React.useState(
        () => typeof window !== 'undefined' && window.matchMedia('(min-width: 80rem)').matches,
    );
    React.useEffect(() => {
        const media = window.matchMedia('(min-width: 80rem)');
        const update = () => {
            setInlineInspector(media.matches);
            if (media.matches) setInspectorOpen(false);
        };
        media.addEventListener('change', update);
        return () => media.removeEventListener('change', update);
    }, []);
    const selectCanvasNode = React.useCallback(
        (id: string) => {
            setSelectedNodeId(id);
            if (!inlineInspector) setInspectorOpen(true);
        },
        [inlineInspector],
    );
    const [pauseOpen, setPauseOpen] = React.useState(false);
    const [pauseCancelRuns, setPauseCancelRuns] = React.useState(false);
    const [pauseBusy, setPauseBusy] = React.useState(false);
    const [pauseError, setPauseError] = React.useState<ApiErrorInfo | null>(null);
    const [triggerOpen, setTriggerOpen] = React.useState(false);
    const [triggerUserId, setTriggerUserId] = React.useState('');
    const [triggerDataText, setTriggerDataText] = React.useState('{}');
    const [triggerDataError, setTriggerDataError] = React.useState<string | null>(null);
    const [triggerError, setTriggerError] = React.useState<ApiErrorInfo | null>(null);
    const [triggerBusy, setTriggerBusy] = React.useState(false);
    const [busyAction, setBusyAction] = React.useState<string | null>(null);
    const [runDetail, setRunDetail] = React.useState<JourneyRun | null>(null);
    const [selectedNodeId, setSelectedNodeId] = React.useState<string | null>(TRIGGER_NODE_ID);
    const [focusRequest, setFocusRequest] = React.useState<{ nodeId: string; nonce: number } | null>(null);
    const [connectTarget, setConnectTarget] = React.useState('');
    const [connectLabel, setConnectLabel] = React.useState('next');
    const [newNodeType, setNewNodeType] = React.useState('send_email');
    const [insertLabel, setInsertLabel] = React.useState('');

    const journeyNodes = draft.nodes;
    const journeyEdges = draft.edges;
    const journeyEntryNodeId = draft.entry_node_id;
    const baseDraft = React.useMemo(() => draftFromJourney(journey), [journey]);
    const draftSerialized = JSON.stringify(draft);
    const baseSerialized = JSON.stringify(baseDraft);
    const dirty = draftSerialized !== baseSerialized;
    const validationFresh =
        validation != null &&
        validation.valid === true &&
        validationVersion === journey?.version &&
        validationSnapshot === draftSerialized &&
        !dirty;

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

    const reloadWithGuard = React.useCallback((options: { only?: string[] } = {}) => {
        allowLeaveRef.current = true;
        router.reload({
            ...options,
            onFinish: () => {
                allowLeaveRef.current = false;
            },
        });
    }, []);

    React.useEffect(() => {
        setDraft(draftFromJourney(journeyProp));
        setSavedJourney(null);
        setValidation(null);
        setValidationVersion(null);
        setValidationSnapshot('');
        const defaultTrigger = asArray<Record<string, unknown>>(journeyProp?.nodes).find(
            (node) => str(node.type) === 'trigger',
        );
        setSelectedNodeId(str(defaultTrigger?.id) ?? TRIGGER_NODE_ID);
    }, [journeyProp?.journey_id, journeyProp?.version, journeyProp?.updated_at]);

    const updateDraft = React.useCallback((updater: (current: JourneyDraft) => JourneyDraft) => {
        setDraft((current) => updater(current));
        setValidation(null);
        setValidationVersion(null);
        setValidationSnapshot('');
    }, []);

    const graph = React.useMemo(
        () => buildJourneyGraph(journeyNodes, journeyEdges, journeyEntryNodeId),
        [journeyNodes, journeyEdges, journeyEntryNodeId],
    );

    // The trigger is a selectable canvas node feeding the entry node. When a
    // definition already carries a real trigger-typed node, that node is the
    // single logical trigger — never render a synthetic twin above it.
    const realTriggerNode = React.useMemo(
        () => asArray<Record<string, unknown>>(journeyNodes).find((node) => str(node.type) === 'trigger') ?? null,
        [journeyNodes],
    );
    const realTriggerNodeId = realTriggerNode ? str(realTriggerNode.id) : undefined;
    const canvasEntryNodeId = realTriggerNodeId ?? TRIGGER_NODE_ID;
    const canvasNodes = React.useMemo(() => {
        const real = asArray<Record<string, unknown>>(journeyNodes);
        if (realTriggerNode) {
            return real;
        }
        const trigger = asObject(journeyProp?.trigger ?? draft.trigger);
        const triggerType = str(trigger.type) ?? 'api';
        const eventName = str(trigger.event);
        const fallbackName =
            triggerType === 'api'
                ? 'Manual / API trigger'
                : triggerType === 'segment_enter'
                  ? 'Segment entry'
                  : triggerType === 'scheduled'
                    ? 'Scheduled trigger'
                    : `Trigger · ${triggerType}`;
        return [
            {
                id: TRIGGER_NODE_ID,
                type: 'trigger',
                name: eventName ?? fallbackName,
                event: eventName,
                trigger_type: triggerType,
                frequency_cap: asObject(trigger.frequency_cap),
            },
            ...real,
        ];
    }, [journeyNodes, journeyProp?.trigger, draft.trigger, realTriggerNode]);
    const canvasEdges = React.useMemo(() => {
        const real = asArray<Record<string, unknown>>(journeyEdges);
        if (realTriggerNode || !journeyEntryNodeId) return real;
        return [{ from: TRIGGER_NODE_ID, to: journeyEntryNodeId, label: 'entry' }, ...real];
    }, [journeyEdges, journeyEntryNodeId, realTriggerNode]);

    if (!journey) {
        return (
            <DashboardLayout>
                <Head title="Journey" />
                <PageHeader title="Journey" />
                <ErrorState error={error ?? { status: 404, code: 'journey_not_found', detail: 'Journey not found.' }} />
            </DashboardLayout>
        );
    }

    const nodes = asArray<Record<string, unknown>>(draft.nodes);
    const edges = asArray<Record<string, unknown>>(draft.edges);
    const selectedNode =
        graph.nodes.find((node) => node.id === selectedNodeId) ??
        graph.nodes.find((node) => node.id === draft.entry_node_id) ??
        graph.nodes[0];
    const isTriggerSelected =
        selectedNodeId === TRIGGER_NODE_ID ||
        (realTriggerNodeId !== undefined && selectedNodeId === realTriggerNodeId) ||
        (selectedNodeId === null && !realTriggerNode);
    // Source for insertion wiring: the selected real node (the entry node
    // while the synthetic trigger is selected). A trigger-typed node is
    // never an insertion source, so no synthetic trigger edges are created.
    const insertSourceNode =
        selectedNode && selectedNode.type !== 'trigger' && selectedNode.type !== 'end' ? selectedNode : null;
    const insertLabels = insertSourceNode ? requiredEdgeLabels(insertSourceNode.raw) : [];
    const effectiveInsertLabel = insertLabels.includes(insertLabel)
        ? insertLabel
        : (insertLabels.find(
              (label) => !edges.some((edge) => str(edge.from) === insertSourceNode?.id && str(edge.label) === label),
          ) ??
          insertLabels[0] ??
          '');
    const outgoingEdges = edges.filter((edge) => str(edge.from) === selectedNode?.id);

    const updateNode = (nodeId: string, patch: Record<string, unknown>) => {
        updateDraft((current) => {
            const currentNodes = asArray<Record<string, unknown>>(current.nodes);
            const before = currentNodes.find((node) => str(node.id) === nodeId);
            const nextNodes = currentNodes.map((node) => (str(node.id) === nodeId ? { ...node, ...patch } : node));
            let nextGoals = asArray<Record<string, unknown>>(current.goals);
            const newGoal = typeof patch.goal === 'string' ? patch.goal : null;
            if (newGoal) {
                const oldGoal = before && typeof before.goal === 'string' ? before.goal : null;
                if (oldGoal && oldGoal !== newGoal) {
                    nextGoals = nextGoals.map((entry) =>
                        str(entry.name) === oldGoal ? { ...entry, name: newGoal } : entry,
                    );
                }
                if (!nextGoals.some((entry) => str(entry.name) === newGoal)) {
                    nextGoals = [...nextGoals, { name: newGoal, event: 'order_completed', window: 'P30D' }];
                }
            }
            return { ...current, nodes: nextNodes, goals: nextGoals };
        });
    };

    const addNode = (requestedLabel?: string) => {
        const id = `node_${Date.now().toString(36)}`;
        const base: Record<string, unknown> = { id, type: newNodeType, name: nodeTypeLabel(newNodeType) };
        if (
            newNodeType === 'send_email' ||
            newNodeType === 'send_sms' ||
            newNodeType === 'send_push' ||
            newNodeType === 'send_in_app'
        ) {
            base.template_id = '';
            base.locale = 'en';
            base.fallback_locale = 'en';
        } else if (newNodeType === 'wait_duration') {
            base.duration = 'PT2H';
        } else if (newNodeType === 'condition') {
            base.rule = {};
        } else if (newNodeType === 'goal') {
            base.goal = 'conversion';
        } else if (newNodeType === 'end') {
            base.outcome = 'completed';
        } else if (newNodeType === 'ab_split') {
            base.variants = [
                { key: 'control', weight: 50 },
                { key: 'variant_b', weight: 50 },
            ];
        } else if (newNodeType === 'wait_until_event') {
            base.event = 'order_completed';
            base.timeout = 'P3D';
        } else if (newNodeType === 'partner_sync') {
            base.flow_id = '';
            base.op = 'add';
            base.on_error = 'continue';
        } else if (newNodeType === 'webhook') {
            base.destination_id = '';
            base.payload = {};
        } else if (newNodeType === 'update_attribute') {
            base.attributes = {};
        }
        // Insert after exactly one chosen output of the source node. An
        // already-wired output keeps its target behind the new node; sibling
        // branch/variant paths are never touched.
        const preview = insertSourceNode
            ? insertNodeEdges(draft.edges, insertSourceNode.raw, base, requestedLabel ?? effectiveInsertLabel)
            : null;
        updateDraft((current) => {
            const nextNodes = [...asArray<Record<string, unknown>>(current.nodes), base];
            const nextEdges = insertSourceNode
                ? insertNodeEdges(current.edges, insertSourceNode.raw, base, requestedLabel ?? effectiveInsertLabel)
                      .edges
                : [...asArray<Record<string, unknown>>(current.edges)];
            const goalName = newNodeType === 'goal' ? 'conversion' : null;
            const currentGoals = asArray<Record<string, unknown>>(current.goals);
            const nextGoals =
                goalName && !currentGoals.some((entry) => str(entry.name) === goalName)
                    ? [...currentGoals, { name: goalName, event: 'order_completed', window: 'P30D' }]
                    : currentGoals;
            return {
                ...current,
                nodes: nextNodes,
                edges: nextEdges,
                goals: nextGoals,
                entry_node_id: current.entry_node_id ?? id,
            };
        });
        if (!insertSourceNode || !preview?.chosenLabel) {
            toast.info('Node added without connections. Connect it from the inspector Connect controls.');
        } else if (preview.replacedTarget && requiredEdgeLabels(base).length === 0) {
            toast.warning(
                `Inserted on the ${preview.chosenLabel} path; the following node is no longer reachable from it. Reconnect it if needed.`,
            );
        } else if (preview.replacedTarget) {
            toast.success(
                `Inserted between this node and its ${preview.chosenLabel} target; the rest of the path is unchanged.`,
            );
        } else {
            toast.success(`Connected on the ${preview.chosenLabel} output.`);
        }
        setSelectedNodeId(id);
    };

    const deleteNode = (nodeId: string) => {
        updateDraft((current) => ({
            ...current,
            nodes: asArray<Record<string, unknown>>(current.nodes).filter((node) => str(node.id) !== nodeId),
            edges: asArray<Record<string, unknown>>(current.edges).filter(
                (edge) => str(edge.from) !== nodeId && str(edge.to) !== nodeId,
            ),
            entry_node_id: current.entry_node_id === nodeId ? null : current.entry_node_id,
        }));
        setSelectedNodeId(null);
    };

    const connectNodes = () => {
        if (!selectedNode || !connectTarget) return;
        const allowed = requiredEdgeLabels(selectedNode.raw);
        const label = allowed.includes(connectLabel) ? connectLabel : (allowed[0] ?? 'next');
        updateDraft((current) => {
            const existing = asArray<Record<string, unknown>>(current.edges).filter(
                (edge) => !(str(edge.from) === selectedNode.id && str(edge.label) === label),
            );
            return {
                ...current,
                edges: [...existing, { from: selectedNode.id, to: connectTarget, label }],
            };
        });
        setConnectTarget('');
    };

    const removeEdge = (index: number) => {
        updateDraft((current) => ({
            ...current,
            edges: asArray<Record<string, unknown>>(current.edges).filter((_, i) => i !== index),
        }));
    };

    const persistDraft = async (): Promise<Journey | null> => {
        if (!journey || !canManage) return null;
        if (!draft.name.trim()) {
            setEditError({ detail: 'Journey name is required.', code: 'invalid_payload' });
            return null;
        }
        setSaveBusy(true);
        setEditError(null);
        const result = await apiPut<Journey>(
            `/v1/journeys/${journey.journey_id}`,
            {
                name: draft.name.trim(),
                description: draft.description?.trim() ? draft.description.trim() : null,
                reentry_policy: draft.reentry_policy,
                trigger: draft.trigger,
                entry_conditions: draft.entry_conditions,
                exit_conditions: draft.exit_conditions,
                goals: draft.goals,
                entry_node_id: draft.entry_node_id,
                nodes: draft.nodes,
                edges: draft.edges,
            },
            { csrf, quiet: true },
        );
        setSaveBusy(false);
        if (result.ok && result.data) {
            setSavedJourney(result.data);
            setDraft(draftFromJourney(result.data));
            setValidation(null);
            setValidationVersion(null);
            setValidationSnapshot('');
            toast.success(`Draft saved as revision v${result.data.version}.`);
            reloadWithGuard({ only: ['runs', 'metrics'] });
            return result.data;
        }
        setEditError(result.error ?? { detail: 'Could not save the draft.' });
        if (result.error) {
            toast.error(result.error.detail ?? 'Could not save the draft.');
        }
        return null;
    };

    const openEdit = () => {
        setEditName(draft.name);
        setEditDescription(draft.description ?? '');
        setEditReentry(draft.reentry_policy);
        setEditDefText(definitionTextFromDraft(draft));
        setEditDefError(null);
        setEditError(null);
        setEditOpen(true);
    };

    const saveEdit = async (event: React.FormEvent) => {
        event.preventDefault();
        setEditError(null);
        const parsed = parseJsonText(editDefText);
        if (!parsed.ok) {
            setEditDefError(parsed.error);
            return;
        }
        if (parsed.value === null || typeof parsed.value !== 'object' || Array.isArray(parsed.value)) {
            setEditDefError('Definition must be a JSON object.');
            return;
        }
        const obj = parsed.value as Record<string, unknown>;
        setEditDefError(null);
        updateDraft((current) => ({
            ...current,
            name: editName.trim(),
            description: editDescription.trim() ? editDescription.trim() : null,
            reentry_policy: editReentry,
            trigger: asObject(obj.trigger ?? current.trigger),
            entry_conditions: obj.entry_conditions ?? null,
            exit_conditions: obj.exit_conditions ?? [],
            goals: obj.goals ?? [],
            entry_node_id: str(obj.entry_node_id),
            nodes: obj.nodes ?? [],
            edges: obj.edges ?? [],
        }));
        setEditOpen(false);
        toast.success('Advanced JSON applied to the draft. Save draft to persist.');
    };

    const validateJourney = async () => {
        if (!journey || !canManage) return;
        setValidateBusy(true);
        let target: Journey | null = journey;
        if (dirty || savedJourney?.version !== journey.version) {
            target = await persistDraft();
        }
        if (!target) {
            setValidateBusy(false);
            return;
        }
        const snapshot = JSON.stringify(draftFromJourney(target));
        const result = await apiPost<ValidationResult>(`/v1/journeys/${target.journey_id}/validate`, {}, { csrf });
        setValidateBusy(false);
        if (result.ok && result.data) {
            setValidation(result.data);
            setValidationVersion(result.data.version ?? target.version);
            setValidationSnapshot(snapshot);
            if (result.data.valid) {
                toast.success('Persisted journey revision is valid.');
            } else {
                toast.error('Journey definition has validation errors.');
            }
        } else {
            setValidation(null);
            setEditError(result.error ?? { detail: 'Validation failed.' });
        }
    };

    const activate = async () => {
        if (!canManage || !validationFresh) {
            toast.error('Save the draft and validate the current version before publishing.');
            return;
        }
        setBusyAction('activate');
        const result = await apiPost<Journey>(
            `/v1/journeys/${journey.journey_id}/activate`,
            { version: journey.version },
            { csrf },
        );
        setBusyAction(null);
        if (result.ok && result.data) {
            toast.success(`Published revision v${result.data.version}.`);
            setSavedJourney(result.data);
            setValidation(null);
            setValidationVersion(null);
            setValidationSnapshot('');
            reloadWithGuard();
        }
    };

    const pause = async () => {
        setPauseBusy(true);
        setPauseError(null);
        const result = await apiPost<Journey>(
            `/v1/journeys/${journey.journey_id}/pause`,
            { cancel_open_runs: pauseCancelRuns },
            { csrf, quiet: true },
        );
        setPauseBusy(false);
        if (result.ok) {
            toast.success(pauseCancelRuns ? 'Journey paused and open runs cancelled.' : 'Journey paused.');
            setPauseOpen(false);
            reloadWithGuard();
        } else {
            setPauseError(result.error);
        }
    };

    const trigger = async (event: React.FormEvent) => {
        event.preventDefault();
        setTriggerError(null);
        const userId = triggerUserId.trim();
        if (!USER_ID_RE.test(userId)) {
            setTriggerError({
                detail: 'user_id must look like usr_ followed by 32 lowercase hex characters.',
                code: 'invalid_payload',
            });
            return;
        }
        const parsed = parseJsonText(triggerDataText);
        if (!parsed.ok) {
            setTriggerDataError(parsed.error);
            return;
        }
        setTriggerDataError(null);
        setTriggerBusy(true);
        const result = await apiPost<Record<string, unknown>>(
            `/v1/journeys/${journey.journey_id}/trigger`,
            { user_id: userId, data: parsed.value },
            { csrf, quiet: true },
        );
        setTriggerBusy(false);
        if (result.ok) {
            toast.success('Journey triggered for user.');
            setTriggerOpen(false);
            setTriggerUserId('');
            reloadWithGuard();
        } else {
            setTriggerError(result.error);
        }
    };

    const cancelRun = async (runId: string) => {
        setBusyAction(`cancel:${runId}`);
        const result = await apiPost(`/v1/journey-runs/${runId}/cancel`, {}, { csrf });
        setBusyAction(null);
        if (result.ok) {
            toast.success('Run cancelled.');
            reloadWithGuard();
        }
    };

    const inspectRun = async (runId: string) => {
        setBusyAction(`inspect:${runId}`);
        const result = await apiGet<JourneyRun>(`/v1/journey-runs/${runId}`, { quiet: true });
        setBusyAction(null);
        if (result.ok && result.data) {
            setRunDetail(result.data);
        } else {
            toast.error(result.error?.detail ?? 'Could not load the run.');
        }
    };

    const validationErrors = validation?.errors ?? [];
    const validationWarnings = validation?.warnings ?? [];
    const triggerType = str(draft.trigger.type) ?? 'api';
    const setTrigger = (trigger: Record<string, unknown>) => {
        updateDraft((current) => ({ ...current, trigger }));
    };
    const nodeMetrics = selectedNode
        ? metrics
              .map((metric) => ({
                  version: metric.version,
                  waiting: metric.live.waiting_by_node[selectedNode.id] ?? 0,
                  branches: metric.branches.filter((branch) => branch.node_id === selectedNode.id),
                  goals: metric.goals_by_node[selectedNode.id] ?? 0,
              }))
              .filter((entry) => entry.waiting > 0 || entry.goals > 0 || entry.branches.length > 0)
        : [];
    const problemNodeId = (entry: ValidationProblem): string | null => {
        const path = entry.path ?? entry.field ?? '';
        if (path === 'trigger' || path.startsWith('trigger.')) {
            return realTriggerNodeId ?? TRIGGER_NODE_ID;
        }
        const nodeMatch = /nodes\[(\d+)\]/.exec(path);
        if (nodeMatch) {
            const node = asArray<Record<string, unknown>>(draft.nodes)[Number(nodeMatch[1])];
            return node ? str(node.id) : null;
        }
        const edgeMatch = /edges\[(\d+)\]/.exec(path);
        if (edgeMatch) {
            const edge = asArray<Record<string, unknown>>(draft.edges)[Number(edgeMatch[1])];
            return edge ? str(edge.from) : null;
        }
        if (path === 'edges' || path === 'nodes') {
            return draft.entry_node_id ?? str(asArray<Record<string, unknown>>(draft.nodes)[0]?.id);
        }
        return null;
    };

    const effectiveSelectedId = isTriggerSelected ? (realTriggerNodeId ?? TRIGGER_NODE_ID) : selectedNode?.id;
    const linkedProblems = effectiveSelectedId
        ? [...validationErrors, ...validationWarnings].filter((entry) => problemNodeId(entry) === effectiveSelectedId)
        : [];
    const localWarningNodeIds = nodes
        .filter((node) => {
            const ty = str(node.type) ?? '';
            if (ty.startsWith('send_')) return !str(node.template_id);
            if (ty === 'partner_sync') return !str(node.flow_id);
            if (ty === 'condition') return Object.keys(asObject(node.rule)).length === 0;
            return false;
        })
        .map((node) => str(node.id))
        .filter((id): id is string => Boolean(id));
    const warningNodeIds = Array.from(
        new Set([
            ...[...validationErrors, ...validationWarnings]
                .map((entry) => problemNodeId(entry))
                .filter((id): id is string => Boolean(id)),
            ...(validation ? [] : localWarningNodeIds),
        ]),
    );
    // Canvas statistics belong only to the displayed revision; never borrow
    // another revision's numbers for a new draft.
    const entryMetrics = metrics.find((metric) => metric.version === journey.version);
    const nodeStats: Record<string, string> = {};
    if (entryMetrics) {
        nodeStats[TRIGGER_NODE_ID] = `${entryMetrics.cumulative.entered.toLocaleString()} entered`;
        if (realTriggerNodeId) {
            nodeStats[realTriggerNodeId] = `${entryMetrics.cumulative.entered.toLocaleString()} entered`;
        }
        for (const node of graph.nodes) {
            const branches = entryMetrics.branches.filter((branch) => branch.node_id === node.id);
            const branchTotal = branches.reduce((sum, branch) => sum + branch.count, 0);
            const goals = entryMetrics.goals_by_node[node.id] ?? 0;
            const waiting = entryMetrics.live.waiting_by_node[node.id];
            const sendStat = entryMetrics.sends_by_node?.[node.id];
            if (node.type === 'trigger') {
                nodeStats[node.id] = `${entryMetrics.cumulative.entered.toLocaleString()} entered`;
            } else if (node.type === 'condition' || node.type === 'ab_split') {
                const trueBranch = branches.find((branch) => branch.decision === 'true');
                nodeStats[node.id] =
                    branchTotal > 0
                        ? trueBranch
                            ? `${branchTotal.toLocaleString()} split · ${((trueBranch.count / branchTotal) * 100).toFixed(0)}% true`
                            : `${branchTotal.toLocaleString()} split`
                        : waiting != null
                          ? `${waiting.toLocaleString()} waiting`
                          : '0 split';
            } else if (sendStat && sendStat.entered > 0) {
                nodeStats[node.id] =
                    `${sendStat.entered.toLocaleString()} · ${((sendStat.converted / sendStat.entered) * 100).toFixed(1)}% converted`;
            } else if (node.type === 'goal' || goals > 0) {
                const entered = entryMetrics.cumulative.entered;
                nodeStats[node.id] =
                    entered > 0
                        ? `${goals.toLocaleString()} · ${((goals / entered) * 100).toFixed(1)}%`
                        : `${goals.toLocaleString()} converted`;
            } else if (waiting != null) {
                nodeStats[node.id] = `${waiting.toLocaleString()} waiting`;
            }
        }
    }
    // Local warning estimate for a freshly loaded draft (server validation
    // remains authoritative once Validate runs).
    const localWarningCount = asArray<Record<string, unknown>>(draft.nodes).filter((node) => {
        const ty = str(node.type) ?? '';
        if (ty.startsWith('send_')) return !str(node.template_id);
        if (ty === 'partner_sync') return !str(node.flow_id);
        if (ty === 'condition') return Object.keys(asObject(node.rule)).length === 0;
        return false;
    }).length;
    const toolbarWarnings = validation ? validationWarnings.length : localWarningCount;
    const toolbarErrors = validation ? validationErrors.length : 0;
    const frequencyCap = asObject(draft.trigger.frequency_cap);
    const quietHours = asObject(draft.trigger.quiet_hours);
    const setFrequencyCap = (patch: Record<string, unknown>) =>
        setTrigger({ ...draft.trigger, frequency_cap: { ...frequencyCap, ...patch } });
    const setQuietHours = (patch: Record<string, unknown>) =>
        setTrigger({ ...draft.trigger, quiet_hours: { ...quietHours, ...patch } });
    const clearQuietHours = () => {
        const trigger = { ...draft.trigger };
        delete trigger.quiet_hours;
        setTrigger(trigger);
    };

    const renderInspector = () => (
        <div className="flex flex-col gap-4">
            {isTriggerSelected ? (
                <div className="flex flex-col gap-3">
                    <div className="border-b border-border pb-3">
                        <span className="rounded-sm bg-primary-tint px-2 py-1 text-[11px] leading-none text-on-primary-tint">
                            Trigger Node
                        </span>
                        <h2 className="mt-2 font-heading text-[15px] leading-5 font-semibold text-foreground">
                            {str(draft.trigger.event) ?? triggerType}
                        </h2>
                    </div>
                    {linkedProblems.length > 0 ? (
                        <div className="flex flex-col gap-1 rounded-sm border border-warning/30 bg-warning-tint p-3 text-[12px] text-on-warning-tint">
                            <p className="font-medium">
                                {linkedProblems.length} validation message
                                {linkedProblems.length === 1 ? '' : 's'}
                            </p>
                            {linkedProblems.map((entry, index) => (
                                <p key={index}>{entry.message}</p>
                            ))}
                        </div>
                    ) : null}
                    <Field label="Trigger type" htmlFor="trigger-node-type">
                        <Select id="trigger-node-type" value={triggerType} onValueChange={(value) => setTrigger({ ...draft.trigger, type: value })} disabled={!canManage}>
                            <SelectTrigger className="w-full">
                                <SelectValue />
                            </SelectTrigger>
                            <SelectContent>
                                <SelectItem value="api">api</SelectItem>
                                <SelectItem value="event">event</SelectItem>
                                <SelectItem value="segment_enter">segment_enter</SelectItem>
                                <SelectItem value="scheduled">scheduled</SelectItem>
                            </SelectContent>
                        </Select>
                    </Field>
                    <Field label="Trigger event" htmlFor="trigger-node-event">
                        <Input
                            id="trigger-node-event"
                            value={str(draft.trigger.event) ?? ''}
                            onChange={(event) =>
                                setTrigger({ ...draft.trigger, type: 'event', event: event.target.value })
                            }
                            disabled={!canManage}
                            placeholder="checkout.started"
                            className="font-mono text-xs"
                        />
                    </Field>
                    {triggerType === 'segment_enter' || triggerType === 'scheduled' ? (
                        <Field label="Segment id" htmlFor="trigger-node-segment">
                            <Input
                                id="trigger-node-segment"
                                value={str(draft.trigger.segment_id) ?? ''}
                                onChange={(event) => setTrigger({ ...draft.trigger, segment_id: event.target.value })}
                                disabled={!canManage}
                                placeholder="segment uuid"
                                className="font-mono text-xs"
                            />
                        </Field>
                    ) : null}
                    {triggerType === 'scheduled' ? (
                        <>
                            <Field label="Cron (5 fields)" htmlFor="trigger-node-cron">
                                <Input
                                    id="trigger-node-cron"
                                    value={str(draft.trigger.cron) ?? ''}
                                    onChange={(event) => setTrigger({ ...draft.trigger, cron: event.target.value })}
                                    disabled={!canManage}
                                    placeholder="0 9 * * 1-5"
                                    className="font-mono text-xs"
                                />
                            </Field>
                            <Field label="Timezone" htmlFor="trigger-node-tz">
                                <Input
                                    id="trigger-node-tz"
                                    value={str(draft.trigger.timezone) ?? ''}
                                    onChange={(event) => setTrigger({ ...draft.trigger, timezone: event.target.value })}
                                    disabled={!canManage}
                                    placeholder="Europe/Berlin"
                                    className="font-mono text-xs"
                                />
                            </Field>
                        </>
                    ) : null}
                    <Field label="Frequency cap" htmlFor="trigger-node-freq">
                        <Select id="trigger-node-freq" value={frequencyCap.window === '7d' ? '7d' : frequencyCap.window === '24h' ? '24h' : ''} onValueChange={(value) => {
                                if (!value) {
                                    const next = { ...draft.trigger };
                                    delete next.frequency_cap;
                                    setTrigger(next);
                                } else {
                                    setFrequencyCap({ window: value, max: 1 });
                                }
                            }} disabled={!canManage}
                            items={{
                                "": "No timed entry cap",
                                "24h": "Max 1 entry per 24 hours",
                                "7d": "Max 1 entry per 7 days",
                            }}>
                            <SelectTrigger className="w-full">
                                <SelectValue />
                            </SelectTrigger>
                            <SelectContent>
                                <SelectItem value="">No timed entry cap</SelectItem>
                                <SelectItem value="24h">Max 1 entry per 24 hours</SelectItem>
                                <SelectItem value="7d">Max 1 entry per 7 days</SelectItem>
                            </SelectContent>
                        </Select>
                    </Field>
                    <div className="grid grid-cols-2 gap-2">
                        <Field label="Quiet start" htmlFor="trigger-node-quiet-start">
                            <Input
                                id="trigger-node-quiet-start"
                                type="time"
                                value={str(quietHours.start) ?? ''}
                                onChange={(event) =>
                                    setQuietHours({ ...quietHours, enabled: true, start: event.target.value })
                                }
                                disabled={!canManage}
                            />
                        </Field>
                        <Field label="Quiet end" htmlFor="trigger-node-quiet-end">
                            <Input
                                id="trigger-node-quiet-end"
                                type="time"
                                value={str(quietHours.end) ?? ''}
                                onChange={(event) =>
                                    setQuietHours({ ...quietHours, enabled: true, end: event.target.value })
                                }
                                disabled={!canManage}
                            />
                        </Field>
                        <Field label="Quiet timezone" htmlFor="trigger-node-quiet-tz" className="col-span-2">
                            <Input
                                id="trigger-node-quiet-tz"
                                value={str(quietHours.timezone) ?? ''}
                                onChange={(event) => setQuietHours({ ...quietHours, timezone: event.target.value })}
                                placeholder="profile timezone, fallback UTC"
                                disabled={!canManage}
                                className="font-mono text-xs"
                            />
                        </Field>
                    </div>
                    {Object.keys(quietHours).length > 0 ? (
                        <button
                            type="button"
                            className="self-start text-[12px] text-muted-foreground hover:text-destructive"
                            disabled={!canManage}
                            onClick={clearQuietHours}
                        >
                            Remove quiet hours
                        </button>
                    ) : null}
                    <p className="text-[11px] text-muted-foreground">
                        Entry-limit and quiet-hours policy applied on entry, on every send, and when waits resume.
                    </p>
                </div>
            ) : selectedNode ? (
                <>
                    <div className="flex items-start justify-between gap-2 border-b border-border pb-3">
                        <div>
                            <span className="rounded-sm bg-primary-tint px-2 py-1 text-[11px] leading-none text-on-primary-tint">
                                {nodeTypeLabel(selectedNode.type)} Node
                            </span>
                            <h2 className="mt-2 font-heading text-[15px] leading-5 font-semibold text-foreground">
                                {selectedNode.name ?? selectedNode.id}
                            </h2>
                        </div>
                        {canManage ? (
                            <Button
                                type="button"
                                variant="ghost"
                                size="icon-xs"
                                aria-label="Delete selected node"
                                title="Delete node"
                                disabled={saveBusy}
                                onClick={() => deleteNode(selectedNode.id)}
                            >
                                <XIcon aria-hidden="true" />
                            </Button>
                        ) : null}
                    </div>
                    {linkedProblems.length > 0 ? (
                        <div className="flex flex-col gap-1 rounded-sm border border-warning/30 bg-warning-tint p-3 text-[12px] text-on-warning-tint">
                            <p className="font-medium">
                                {linkedProblems.length} validation message
                                {linkedProblems.length === 1 ? '' : 's'}
                            </p>
                            {linkedProblems.map((entry, index) => (
                                <p key={index}>{entry.message}</p>
                            ))}
                        </div>
                    ) : null}
                    <NodeDraftFields
                        key={selectedNode.id}
                        node={selectedNode.raw}
                        disabled={!canManage || saveBusy}
                        templates={templates}
                        onPatch={(patch) => updateNode(selectedNode.id, patch)}
                    />
                    {outgoingEdges.length > 0 ? (
                        <div>
                            <h3 className="mb-1.5 text-[12px] font-medium tracking-wider text-muted-foreground uppercase">
                                Outgoing paths
                            </h3>
                            <ul className="flex flex-col gap-1 text-xs">
                                {outgoingEdges.map((edge, index) => {
                                    const originalIndex = edges.findIndex((candidate) => candidate === edge);
                                    return (
                                        <li key={index} className="flex items-center justify-between gap-2 font-mono">
                                            <span className="rounded-sm bg-muted px-1.5 py-0.5 text-[10px]">
                                                {str(edge.label) ?? 'next'}
                                            </span>
                                            <span aria-hidden="true">→</span>
                                            <span className="min-w-0 flex-1 truncate">{str(edge.to) ?? '—'}</span>
                                            {canManage && originalIndex >= 0 ? (
                                                <button
                                                    type="button"
                                                    aria-label="Remove edge"
                                                    className="text-muted-foreground hover:text-destructive"
                                                    onClick={() => removeEdge(originalIndex)}
                                                >
                                                    <XIcon className="size-3.5" aria-hidden="true" />
                                                </button>
                                            ) : null}
                                        </li>
                                    );
                                })}
                            </ul>
                        </div>
                    ) : null}
                    {canManage && selectedNode.type !== 'end' ? (
                        <div className="flex flex-col gap-2 border-t border-border pt-3">
                            <Label htmlFor="journey-connect-target" className="text-[12px]">
                                Connect to node
                            </Label>
                            <div className="flex gap-2">
                                <Select value={
                                        requiredEdgeLabels(selectedNode.raw).includes(connectLabel)
                                            ? connectLabel
                                            : (requiredEdgeLabels(selectedNode.raw)[0] ?? 'next')
                                    } onValueChange={(value) => setConnectLabel(value ?? '')}>
                                    <SelectTrigger aria-label="Edge label" className="w-28 shrink-0 font-mono text-xs">
                                        <SelectValue />
                                    </SelectTrigger>
                                    <SelectContent>
                                        {requiredEdgeLabels(selectedNode.raw).map((label) => (
                                            <SelectItem key={label} value={label}>
                                                {label}
                                            </SelectItem>
                                        ))}
                                    </SelectContent>
                                </Select>
                                <Select id="journey-connect-target" value={connectTarget} onValueChange={(value) => setConnectTarget(value ?? '')}
                                    items={{
                                        "": 'Select target…',
                                        ...Object.fromEntries(
                                            graph.nodes.filter((node) => node.id !== selectedNode.id).map((node) => [node.id, node.name ?? node.id]),
                                        ),
                                    }}>
                                    <SelectTrigger className="min-w-0 flex-1">
                                        <SelectValue />
                                    </SelectTrigger>
                                    <SelectContent>
                                        <SelectItem value="">Select target…</SelectItem>
                                        {graph.nodes
                                            .filter((node) => node.id !== selectedNode.id)
                                            .map((node) => (
                                                <SelectItem key={node.id} value={node.id}>
                                                    {node.name ?? node.id}
                                                </SelectItem>
                                            ))}
                                    </SelectContent>
                                </Select>
                                <Button
                                    type="button"
                                    size="xs"
                                    variant="outline"
                                    disabled={!connectTarget}
                                    onClick={connectNodes}
                                >
                                    Connect
                                </Button>
                            </div>
                        </div>
                    ) : null}
                    {nodeMetrics.length > 0 ? (
                        <div>
                            <h3 className="mb-1.5 text-[12px] font-medium tracking-wider text-muted-foreground uppercase">
                                Node statistics
                            </h3>
                            <ul className="flex flex-col gap-2 text-xs">
                                {nodeMetrics.map((entry) => (
                                    <li key={entry.version} className="border border-border p-2">
                                        <p className="font-mono text-[11px] font-semibold">v{entry.version}</p>
                                        <p>
                                            Live waiting: <strong className="tabular-nums">{entry.waiting}</strong>
                                        </p>
                                        <p>
                                            Cumulative goals: <strong className="tabular-nums">{entry.goals}</strong>
                                        </p>
                                        {entry.branches.length > 0 ? (
                                            <p className="mt-1 text-muted-foreground">
                                                Branch decisions (cumulative):{' '}
                                                {entry.branches
                                                    .map((branch) => `${branch.decision}=${branch.count}`)
                                                    .join(' · ')}
                                            </p>
                                        ) : null}
                                    </li>
                                ))}
                            </ul>
                        </div>
                    ) : null}
                    <details className="text-[12px] text-muted-foreground">
                        <summary className="cursor-pointer select-none">Node JSON</summary>
                        <JsonView value={selectedNode.raw} label="Node JSON" />
                    </details>
                </>
            ) : (
                <p className="text-sm text-muted-foreground">Select a node on the canvas.</p>
            )}

            <div className="flex flex-col gap-2 border-t border-border pt-4">
                <h3 className="text-[12px] font-medium tracking-wider text-muted-foreground uppercase">Add node</h3>
                {insertSourceNode && insertLabels.length > 0 ? (
                    <Field label="Insert after output" htmlFor="journey-insert-after">
                        <Select id="journey-insert-after" value={effectiveInsertLabel} onValueChange={(value) => setInsertLabel(value ?? '')} disabled={!canManage}
                            items={Object.fromEntries(insertLabels.map((label) => [
                                label,
                                label +
                                    (edges.some((edge) => str(edge.from) === insertSourceNode.id && str(edge.label) === label)
                                        ? ' (already connected — new node goes before its target)'
                                        : ''),
                            ]))}>
                            <SelectTrigger className="w-full">
                                <SelectValue />
                            </SelectTrigger>
                            <SelectContent>
                                {insertLabels.map((label) => {
                                    const wired = edges.some(
                                        (edge) => str(edge.from) === insertSourceNode.id && str(edge.label) === label,
                                    );
                                    return (
                                        <SelectItem key={label} value={label}>
                                            {label}
                                            {wired ? ' (already connected — new node goes before its target)' : ''}
                                        </SelectItem>
                                    );
                                })}
                            </SelectContent>
                        </Select>
                    </Field>
                ) : null}
                <div className="flex gap-2">
                    <Select value={newNodeType} onValueChange={(value) => setNewNodeType(value ?? '')} disabled={!canManage}
                        items={{
                            "send_email": "Action \u00b7 Email",
                            "send_sms": "Action \u00b7 SMS",
                            "send_push": "Action \u00b7 Push",
                            "send_in_app": "Action \u00b7 In-App",
                            "wait_duration": "Wait",
                            "wait_until_event": "Wait for event",
                            "condition": "Branch condition",
                            "ab_split": "A/B split",
                            "webhook": "Webhook",
                            "partner_sync": "Audience sync (partner)",
                            "update_attribute": "Update attribute",
                            "goal": "Goal",
                            "end": "Exit",
                        }}>
                        <SelectTrigger aria-label="New node type" className="min-w-0 flex-1">
                            <SelectValue />
                        </SelectTrigger>
                        <SelectContent>
                            <SelectItem value="send_email">Action · Email</SelectItem>
                            <SelectItem value="send_sms">Action · SMS</SelectItem>
                            <SelectItem value="send_push">Action · Push</SelectItem>
                            <SelectItem value="send_in_app">Action · In-App</SelectItem>
                            <SelectItem value="wait_duration">Wait</SelectItem>
                            <SelectItem value="wait_until_event">Wait for event</SelectItem>
                            <SelectItem value="condition">Branch condition</SelectItem>
                            <SelectItem value="ab_split">A/B split</SelectItem>
                            <SelectItem value="webhook">Webhook</SelectItem>
                            <SelectItem value="partner_sync">Audience sync (partner)</SelectItem>
                            <SelectItem value="update_attribute">Update attribute</SelectItem>
                            <SelectItem value="goal">Goal</SelectItem>
                            <SelectItem value="end">Exit</SelectItem>
                        </SelectContent>
                    </Select>
                    <Button
                        type="button"
                        size="sm"
                        variant="outline"
                        disabled={!canManage}
                        onClick={() => addNode(effectiveInsertLabel || undefined)}
                    >
                        <PlusIcon data-icon="inline-start" aria-hidden="true" /> Add
                    </Button>
                </div>
            </div>
        </div>
    );

    const liveVersion = journey.active_version;
    const hasUnpublishedDraft = liveVersion != null && liveVersion !== journey.version;
    const canPublish =
        journey.status === 'draft' ||
        journey.status === 'paused' ||
        (journey.status === 'active' && hasUnpublishedDraft);
    const publishBlockedReason = dirty
        ? 'Save the draft and validate this revision before publishing.'
        : validation != null && validation.valid !== true
          ? 'Fix validation errors before publishing.'
          : 'Run Validate to enable publishing.';

    return (
        <DashboardLayout>
            <Head title={journey ? `Journey ${journey.name}` : 'Journey'} />
            <h1 id="page-heading" tabIndex={-1} className="sr-only">
                {draft.name || journey.name}
            </h1>
            <div className="mb-4 flex min-h-12 flex-wrap items-center justify-between gap-3 border-b border-border pb-3">
                <div className="flex min-w-0 flex-wrap items-center gap-2">
                    <span className="truncate font-heading text-[15px] leading-5 font-semibold text-foreground">
                        {draft.name || journey.name} (v{journey.version})
                    </span>
                    <span
                        className={cn(
                            'rounded-sm px-2 py-1 text-[12px] leading-none',
                            journey.status === 'active'
                                ? 'bg-success-tint text-on-success-tint'
                                : toolbarErrors > 0 || toolbarWarnings > 0
                                  ? 'bg-warning-tint text-on-warning-tint'
                                  : 'bg-muted text-muted-foreground',
                        )}
                    >
                        {journey.status === 'active'
                            ? hasUnpublishedDraft
                                ? `Live v${liveVersion}`
                                : `Published v${journey.version}`
                            : journey.status === 'draft'
                              ? `Draft v${journey.version}`
                              : journey.status}
                        {toolbarErrors > 0 && journey.status !== 'active'
                            ? ` · ${toolbarErrors} error${toolbarErrors === 1 ? '' : 's'}`
                            : ''}
                        {toolbarWarnings > 0 && journey.status !== 'active'
                            ? ` · ${toolbarWarnings} warning${toolbarWarnings === 1 ? '' : 's'}`
                            : ''}
                    </span>
                    {hasUnpublishedDraft ? (
                        <span className="rounded-sm bg-warning-tint px-2 py-1 text-[12px] leading-none text-on-warning-tint">
                            Draft v{journey.version} unpublished
                        </span>
                    ) : null}
                    {dirty ? (
                        <span className="rounded-sm bg-warning-tint px-2 py-1 text-[12px] leading-none text-on-warning-tint">
                            Unsaved changes
                        </span>
                    ) : null}
                </div>
                <div className="flex flex-wrap items-center gap-2">
                    {canManage ? (
                        <>
                            <Button
                                type="button"
                                variant="outline"
                                size="sm"
                                className="h-8"
                                disabled={saveBusy || !dirty}
                                onClick={() => void persistDraft()}
                            >
                                <FloppyDiskIcon data-icon="inline-start" aria-hidden="true" />
                                {saveBusy ? 'Saving…' : 'Save Draft'}
                            </Button>
                            <Button
                                type="button"
                                variant="outline"
                                size="sm"
                                className="h-8"
                                disabled={validateBusy || saveBusy}
                                onClick={() => void validateJourney()}
                            >
                                <ShieldCheckIcon data-icon="inline-start" aria-hidden="true" />
                                {validateBusy ? 'Validating…' : 'Validate'}
                            </Button>
                            {canPublish ? (
                                <>
                                    {!validationFresh ? (
                                        <span role="status" className="text-[11px] text-muted-foreground">
                                            {publishBlockedReason}
                                        </span>
                                    ) : null}
                                    <Button
                                        type="button"
                                        size="sm"
                                        className="h-8"
                                        disabled={busyAction === 'activate' || saveBusy || !validationFresh}
                                        title={
                                            validationFresh
                                                ? 'Publish the validated current revision'
                                                : publishBlockedReason
                                        }
                                        onClick={() => void activate()}
                                    >
                                        <PlayIcon data-icon="inline-start" aria-hidden="true" />
                                        {busyAction === 'activate'
                                            ? 'Publishing…'
                                            : `Publish v${journey.version}`}
                                    </Button>
                                </>
                            ) : null}
                            <details className="relative">
                                <summary className="inline-flex h-8 cursor-pointer items-center rounded-md border border-border bg-card px-2 text-[12px] font-medium text-foreground hover:bg-muted">
                                    More
                                </summary>
                                <div className="absolute top-9 right-0 z-30 flex w-48 flex-col gap-1 border border-border bg-card p-1 shadow-md">
                                    {dirty ? (
                                        <button
                                            type="button"
                                            className="px-2 py-1.5 text-left text-[12px] hover:bg-muted"
                                            disabled={saveBusy}
                                            onClick={() => {
                                                setDraft(draftFromJourney(journey));
                                                setValidation(null);
                                                setEditError(null);
                                            }}
                                        >
                                            Discard changes
                                        </button>
                                    ) : null}
                                    <button
                                        type="button"
                                        className="flex items-center gap-2 px-2 py-1.5 text-left text-[12px] hover:bg-muted"
                                        onClick={() => {
                                            openEdit();
                                            const dialog =
                                                document.querySelector<HTMLElement>('[data-slot="dialog-content"]');
                                            dialog?.focus();
                                        }}
                                    >
                                        <PencilSimpleIcon className="size-3.5" aria-hidden="true" /> Advanced JSON
                                    </button>
                                    {journey.status === 'active' ? (
                                        <>
                                            <button
                                                type="button"
                                                className="flex items-center gap-2 px-2 py-1.5 text-left text-[12px] hover:bg-muted"
                                                onClick={() => {
                                                    setPauseCancelRuns(false);
                                                    setPauseError(null);
                                                    setPauseOpen(true);
                                                }}
                                            >
                                                <SquareIcon className="size-3.5" aria-hidden="true" /> Pause
                                            </button>
                                            <button
                                                type="button"
                                                className="flex items-center gap-2 px-2 py-1.5 text-left text-[12px] hover:bg-muted"
                                                onClick={() => {
                                                    setTriggerUserId('');
                                                    setTriggerDataText('{}');
                                                    setTriggerDataError(null);
                                                    setTriggerError(null);
                                                    setTriggerOpen(true);
                                                }}
                                            >
                                                <PaperPlaneTiltIcon className="size-3.5" aria-hidden="true" /> Trigger
                                            </button>
                                        </>
                                    ) : null}
                                </div>
                            </details>
                        </>
                    ) : (
                        <Badge variant="secondary">Read-only</Badge>
                    )}
                </div>
            </div>

            {!canManage ? (
                <p role="status" className="mb-4 border border-border bg-card px-3 py-2 text-xs text-muted-foreground">
                    Read-only: journey edits and publishing require the admin scope.
                </p>
            ) : null}

            {editError ? (
                <div className="mb-4">
                    <ProblemAlert error={editError} />
                </div>
            ) : null}

            {validation ? (
                <div
                    role={validationErrors.length > 0 ? 'alert' : 'status'}
                    className={
                        validationErrors.length > 0 || !validationFresh
                            ? 'mb-6 border border-destructive/50 bg-card px-4 py-3 text-sm'
                            : 'mb-6 border border-border bg-card px-4 py-3 text-sm'
                    }
                >
                    <p className="font-semibold tracking-wide uppercase">
                        {!validationFresh
                            ? 'Stale validation — draft changed or saved as a newer revision. Save and validate again before publishing.'
                            : validation.valid
                              ? validationWarnings.length > 0
                                  ? `Revision v${validationVersion} is valid with ${validationWarnings.length} warning(s).`
                                  : `Revision v${validationVersion} is valid.`
                              : `${validationErrors.length} validation error(s).`}
                    </p>
                    {validationErrors.length > 0 ? (
                        <ul className="mt-2 flex list-disc flex-col gap-1 pl-5 text-xs text-destructive">
                            {validationErrors.map((entry, index) => {
                                const nodeId = problemNodeId(entry);
                                return (
                                    <li key={index}>
                                        {entry.path || entry.field ? (
                                            <code className="font-mono">{entry.path ?? entry.field}</code>
                                        ) : null}{' '}
                                        {entry.message}
                                        {entry.code === 'journey_template_missing'
                                            ? ' Open the node and assign an existing template of the matching channel.'
                                            : ''}{' '}
                                        {entry.code ? (
                                            <span className="text-muted-foreground">({entry.code})</span>
                                        ) : null}
                                        {nodeId ? (
                                            <Button
                                                type="button"
                                                size="xs"
                                                variant="outline"
                                                className="ml-2"
                                                onClick={() => {
                                                    selectCanvasNode(nodeId);
                                                    setFocusRequest({ nodeId, nonce: Date.now() });
                                                }}
                                            >
                                                {nodeId === TRIGGER_NODE_ID || nodeId === realTriggerNodeId
                                                    ? 'Select trigger'
                                                    : `Select node ${nodeId}`}
                                            </Button>
                                        ) : null}
                                    </li>
                                );
                            })}
                        </ul>
                    ) : null}
                    {validationWarnings.length > 0 ? (
                        <ul className="mt-2 flex list-disc flex-col gap-0.5 pl-5 text-xs text-muted-foreground">
                            {validationWarnings.map((entry, index) => {
                                const nodeId = problemNodeId(entry);
                                return (
                                    <li key={index}>
                                        {entry.path || entry.field ? (
                                            <code className="font-mono">{entry.path ?? entry.field}</code>
                                        ) : null}{' '}
                                        {entry.message}
                                        {nodeId ? (
                                            <Button
                                                type="button"
                                                size="xs"
                                                variant="ghost"
                                                className="ml-2"
                                                onClick={() => {
                                                    selectCanvasNode(nodeId);
                                                    setFocusRequest({ nodeId, nonce: Date.now() });
                                                }}
                                            >
                                                {nodeId === TRIGGER_NODE_ID || nodeId === realTriggerNodeId
                                                    ? 'Link trigger'
                                                    : `Link ${nodeId}`}
                                            </Button>
                                        ) : null}
                                    </li>
                                );
                            })}
                        </ul>
                    ) : null}
                    <Button
                        type="button"
                        variant="ghost"
                        size="sm"
                        className="mt-2"
                        onClick={() => setValidation(null)}
                    >
                        Dismiss
                    </Button>
                </div>
            ) : null}

            <div className="grid gap-4 xl:grid-cols-[minmax(0,1fr)_340px]">
                <div className="min-w-0 overflow-hidden border border-border bg-card">
                    <div className="flex flex-wrap items-center justify-between gap-2 border-b border-border px-4 py-2">
                        <p className="text-[12px] text-muted-foreground">
                            Revision {journey.version} · {nodes.length} node{nodes.length === 1 ? '' : 's'} ·{' '}
                            {edges.length} edge{edges.length === 1 ? '' : 's'} · {draft.reentry_policy} re-entry ·{' '}
                            {entryMetrics
                                ? `canvas stats v${entryMetrics.version}`
                                : `no run stats for v${journey.version}`}
                        </p>
                        <Button
                            type="button"
                            variant="outline"
                            size="sm"
                            className="h-7 text-[12px] xl:hidden"
                            onClick={() => setInspectorOpen(true)}
                        >
                            Inspect node
                        </Button>
                    </div>
                    <JourneyCanvas
                        nodes={canvasNodes}
                        edges={canvasEdges}
                        entryNodeId={canvasEntryNodeId}
                        selectedNodeId={selectedNodeId}
                        warningNodeIds={warningNodeIds}
                        nodeStats={nodeStats}
                        focusRequest={focusRequest}
                        onSelectNode={selectCanvasNode}
                    />
                </div>

                {inlineInspector && (
                    <aside className="flex min-w-0 flex-col gap-4 self-stretch">
                        <div className="max-h-[calc(100vh-320px)] min-h-[420px] flex-1 overflow-y-auto border border-border bg-card p-4">
                            {renderInspector()}
                        </div>
                    </aside>
                )}

                <details className="min-w-0 rounded-md border border-border bg-card xl:col-span-2">
                    <summary className="cursor-pointer px-4 py-3 text-[13px] font-medium text-foreground">
                        Versions, draft settings &amp; policy data
                        <span className="ml-2 text-[12px] font-normal text-muted-foreground">
                            {metrics.length} version{metrics.length === 1 ? '' : 's'} · raw trigger/condition/goal JSON
                        </span>
                    </summary>
                    <div className="grid gap-4 border-t border-border p-4 lg:grid-cols-2">
                        <Card>
                            <CardHeader>
                                <CardTitle>Performance by version</CardTitle>
                                <CardDescription>Live state and cumulative counts are kept separate.</CardDescription>
                            </CardHeader>
                            <CardContent className="flex flex-col gap-4">
                                {metrics.length === 0 ? (
                                    <p className="text-sm text-muted-foreground">No recorded runs yet.</p>
                                ) : (
                                    metrics.map((metric) => (
                                        <div key={metric.version} className="border border-border p-2 text-xs">
                                            <p className="mb-1 font-mono text-[11px] font-semibold">
                                                v{metric.version}
                                            </p>
                                            <dl className="grid grid-cols-2 gap-x-3 gap-y-1">
                                                <div>
                                                    <dt className="text-muted-foreground">Live running</dt>
                                                    <dd className="tabular-nums">{metric.live.running}</dd>
                                                </div>
                                                <div>
                                                    <dt className="text-muted-foreground">Live waiting</dt>
                                                    <dd className="tabular-nums">{metric.live.waiting}</dd>
                                                </div>
                                                <div>
                                                    <dt className="text-muted-foreground">Cumulative entered</dt>
                                                    <dd className="tabular-nums">{metric.cumulative.entered}</dd>
                                                </div>
                                                <div>
                                                    <dt className="text-muted-foreground">Cumulative goals</dt>
                                                    <dd className="tabular-nums">{metric.cumulative.goals}</dd>
                                                </div>
                                                <div>
                                                    <dt className="text-muted-foreground">Completed / exited</dt>
                                                    <dd className="tabular-nums">
                                                        {metric.cumulative.completed} / {metric.cumulative.exited}
                                                    </dd>
                                                </div>
                                                <div>
                                                    <dt className="text-muted-foreground">Cancelled / failed</dt>
                                                    <dd className="tabular-nums">
                                                        {metric.cumulative.cancelled} / {metric.cumulative.failed}
                                                    </dd>
                                                </div>
                                            </dl>
                                            {Object.keys(metric.live.waiting_by_node).length > 0 ? (
                                                <p className="mt-2 text-[11px] text-muted-foreground">
                                                    Waiting nodes (live):{' '}
                                                    {Object.entries(metric.live.waiting_by_node)
                                                        .map(([nodeId, count]) => `${nodeId}=${count}`)
                                                        .join(' · ')}
                                                </p>
                                            ) : null}
                                            {metric.branches.length > 0 ? (
                                                <p className="mt-1 text-[11px] text-muted-foreground">
                                                    Branch decisions (cumulative):{' '}
                                                    {metric.branches
                                                        .map(
                                                            (branch) =>
                                                                `${branch.node_id}:${branch.decision}=${branch.count}`,
                                                        )
                                                        .join(' · ')}
                                                </p>
                                            ) : null}
                                        </div>
                                    ))
                                )}
                            </CardContent>
                        </Card>

                        <Card>
                            <CardHeader>
                                <CardTitle>Draft settings</CardTitle>
                                <CardDescription>
                                    Bind trigger and metadata to the same saved draft definition.
                                </CardDescription>
                            </CardHeader>
                            <CardContent className="flex flex-col gap-3">
                                <Field label="Name" htmlFor="draft-journey-name">
                                    <Input
                                        id="draft-journey-name"
                                        value={draft.name}
                                        onChange={(event) =>
                                            updateDraft((current) => ({ ...current, name: event.target.value }))
                                        }
                                        disabled={!canManage}
                                        maxLength={200}
                                    />
                                </Field>
                                <Field label="Description" htmlFor="draft-journey-description">
                                    <Input
                                        id="draft-journey-description"
                                        value={draft.description ?? ''}
                                        onChange={(event) =>
                                            updateDraft((current) => ({
                                                ...current,
                                                description: event.target.value.trim() ? event.target.value : null,
                                            }))
                                        }
                                        disabled={!canManage}
                                    />
                                </Field>
                                <Field
                                    label="Re-entry policy"
                                    htmlFor="draft-journey-reentry"
                                    hint="Timed entry caps (24h/7d) are enforced atomically on every entry path."
                                >
                                    <Select id="draft-journey-reentry" value={draft.reentry_policy} onValueChange={(value) =>
                                            updateDraft((current) => ({
                                                ...current,
                                                reentry_policy: value ?? '',
                                            }))
                                        } disabled={!canManage}>
                                        <SelectTrigger>
                                            <SelectValue />
                                        </SelectTrigger>
                                        <SelectContent>
                                            <SelectItem value="never">never</SelectItem>
                                            <SelectItem value="after_completion">
                                                after_completion
                                            </SelectItem>
                                            <SelectItem value="always">always</SelectItem>
                                        </SelectContent>
                                    </Select>
                                </Field>
                                <Field label="Trigger type" htmlFor="draft-journey-trigger-type">
                                    <Select id="draft-journey-trigger-type" value={triggerType} onValueChange={(value) => setTrigger({ ...draft.trigger, type: value })} disabled={!canManage}>
                                        <SelectTrigger>
                                            <SelectValue />
                                        </SelectTrigger>
                                        <SelectContent>
                                            <SelectItem value="api">api</SelectItem>
                                            <SelectItem value="event">event</SelectItem>
                                            <SelectItem value="segment_enter">segment_enter</SelectItem>
                                            <SelectItem value="scheduled">scheduled</SelectItem>
                                        </SelectContent>
                                    </Select>
                                </Field>
                                {triggerType === 'event' ? (
                                    <Field label="Trigger event" htmlFor="draft-journey-trigger-event">
                                        <Input
                                            id="draft-journey-trigger-event"
                                            value={str(draft.trigger.event) ?? ''}
                                            onChange={(event) =>
                                                setTrigger({
                                                    ...draft.trigger,
                                                    type: 'event',
                                                    event: event.target.value,
                                                })
                                            }
                                            disabled={!canManage}
                                            className="font-mono text-xs"
                                            placeholder="order_completed"
                                        />
                                    </Field>
                                ) : null}
                                {triggerType === 'segment_enter' || triggerType === 'scheduled' ? (
                                    <Field label="Segment id" htmlFor="draft-journey-trigger-segment">
                                        <Input
                                            id="draft-journey-trigger-segment"
                                            value={str(draft.trigger.segment_id) ?? ''}
                                            onChange={(event) =>
                                                setTrigger({ ...draft.trigger, segment_id: event.target.value })
                                            }
                                            disabled={!canManage}
                                            className="font-mono text-xs"
                                        />
                                    </Field>
                                ) : null}
                                {triggerType === 'scheduled' ? (
                                    <>
                                        <Field label="Cron (5 fields)" htmlFor="draft-journey-trigger-cron">
                                            <Input
                                                id="draft-journey-trigger-cron"
                                                value={str(draft.trigger.cron) ?? ''}
                                                onChange={(event) =>
                                                    setTrigger({ ...draft.trigger, cron: event.target.value })
                                                }
                                                disabled={!canManage}
                                                className="font-mono text-xs"
                                            />
                                        </Field>
                                        <Field label="Timezone" htmlFor="draft-journey-trigger-tz">
                                            <Input
                                                id="draft-journey-trigger-tz"
                                                value={str(draft.trigger.timezone) ?? ''}
                                                onChange={(event) =>
                                                    setTrigger({ ...draft.trigger, timezone: event.target.value })
                                                }
                                                disabled={!canManage}
                                                className="font-mono text-xs"
                                            />
                                        </Field>
                                    </>
                                ) : null}
                                <DefinitionList
                                    items={[
                                        ['journey_id', <ShortId key="id" value={journey.journey_id} />],
                                        ['entry_node_id', draft.entry_node_id ?? '—'],
                                        ['created_at', <Ts key="c" value={journey.created_at} />],
                                        ['updated_at', <Ts key="u" value={journey.updated_at} />],
                                    ]}
                                />
                                <JsonView value={draft.trigger} label="Trigger JSON" />
                                <JsonView value={draft.entry_conditions} label="Entry conditions JSON" />
                                <JsonView value={draft.exit_conditions} label="Exit conditions JSON" />
                                <JsonView value={draft.goals} label="Goals JSON" />
                            </CardContent>
                        </Card>
                    </div>
                </details>
            </div>

            <Sheet open={!inlineInspector && inspectorOpen} onOpenChange={setInspectorOpen}>
                <SheetContent
                    side="right"
                    className="flex w-full flex-col overflow-y-auto data-[side=right]:w-full data-[side=right]:sm:max-w-[340px]"
                >
                    <SheetHeader>
                        <SheetTitle>Node inspector</SheetTitle>
                        <SheetDescription>
                            {isTriggerSelected
                                ? 'Trigger'
                                : selectedNode
                                  ? nodeTypeLabel(selectedNode.type)
                                  : 'No node selected.'}
                        </SheetDescription>
                    </SheetHeader>
                    <div className="px-4 pb-4">{renderInspector()}</div>
                </SheetContent>
            </Sheet>

            <details className="mt-4 rounded-md border border-border bg-card">
                <summary className="cursor-pointer px-4 py-3 text-[13px] font-medium text-foreground">
                    Runs &amp; triggers
                    <span className="ml-2 text-[12px] font-normal text-muted-foreground">
                        Run timeline per user, filters and cancel actions
                    </span>
                </summary>
                <div className="border-t border-border p-4">
                    <form
                        method="get"
                        action={`/journeys/${journey.journey_id}`}
                        className="mb-4 flex flex-wrap items-end gap-3"
                    >
                        <div className="space-y-1">
                            <Label htmlFor="runs-status">status</Label>
                            <Input
                                id="runs-status"
                                name="status"
                                defaultValue={filters?.status ?? ''}
                                placeholder="status"
                                className="w-40"
                            />
                        </div>
                        <div className="space-y-1">
                            <Label htmlFor="runs-user">user_id</Label>
                            <Input
                                id="runs-user"
                                name="user_id"
                                defaultValue={filters?.user_id ?? ''}
                                placeholder="usr_…"
                                className="w-64 font-mono text-xs"
                            />
                        </div>
                        <Button type="submit" variant="outline" size="sm">
                            Filter
                        </Button>
                    </form>

                    {runs && runs.data.length > 0 ? (
                        <>
                            <Table>
                                <caption className="sr-only">Journey runs</caption>
                                <TableHeader>
                                    <TableRow>
                                        <TableHead scope="col">Run</TableHead>
                                        <TableHead scope="col">User</TableHead>
                                        <TableHead scope="col">Status</TableHead>
                                        <TableHead scope="col">Version</TableHead>
                                        <TableHead scope="col">Current node</TableHead>
                                        <TableHead scope="col">Waiting</TableHead>
                                        <TableHead scope="col">Started</TableHead>
                                        <TableHead scope="col">Ended</TableHead>
                                        <TableHead scope="col">Actions</TableHead>
                                    </TableRow>
                                </TableHeader>
                                <TableBody>
                                    {runs.data.map((run) => (
                                        <TableRow key={run.run_id}>
                                            <TableCell>
                                                <ShortId value={run.run_id} />
                                            </TableCell>
                                            <TableCell>
                                                <Link
                                                    href={`/profiles/${run.user_id}`}
                                                    className="font-mono text-xs underline-offset-4 hover:underline"
                                                >
                                                    {run.user_id}
                                                </Link>
                                            </TableCell>
                                            <TableCell>
                                                <StatusBadge value={run.status} />
                                                {run.goal_name ? (
                                                    <Badge variant="outline" className="ml-2">
                                                        {run.goal_name}
                                                    </Badge>
                                                ) : null}
                                                {run.end_reason ? (
                                                    <span className="ml-2 text-xs text-muted-foreground">
                                                        {run.end_reason}
                                                    </span>
                                                ) : null}
                                            </TableCell>
                                            <TableCell>{run.journey_version}</TableCell>
                                            <TableCell className="font-mono text-xs">
                                                {run.current_node_id ?? '—'}
                                            </TableCell>
                                            <TableCell className="text-xs">{waitingText(run) ?? '—'}</TableCell>
                                            <TableCell>
                                                <Ts value={run.started_at} />
                                            </TableCell>
                                            <TableCell>
                                                <Ts value={run.ended_at} />
                                            </TableCell>
                                            <TableCell>
                                                <div className="flex items-center gap-2">
                                                    <Button
                                                        type="button"
                                                        size="sm"
                                                        variant="ghost"
                                                        disabled={busyAction === `inspect:${run.run_id}`}
                                                        onClick={() => void inspectRun(run.run_id)}
                                                    >
                                                        {busyAction === `inspect:${run.run_id}`
                                                            ? 'Loading…'
                                                            : 'Inspect'}
                                                    </Button>
                                                    {canManage &&
                                                    ['running', 'waiting', 'active'].includes(run.status) ? (
                                                        <Button
                                                            type="button"
                                                            size="sm"
                                                            variant="outline"
                                                            disabled={busyAction === `cancel:${run.run_id}`}
                                                            onClick={() => void cancelRun(run.run_id)}
                                                        >
                                                            {busyAction === `cancel:${run.run_id}`
                                                                ? 'Cancelling…'
                                                                : 'Cancel'}
                                                        </Button>
                                                    ) : null}
                                                </div>
                                            </TableCell>
                                        </TableRow>
                                    ))}
                                </TableBody>
                            </Table>
                            <NextPage nextCursor={runs.next_cursor} />
                        </>
                    ) : (
                        <EmptyState
                            title="No runs"
                            message="No runs match this journey and filter yet. Trigger a run for a profile user."
                        />
                    )}
                </div>
            </details>

            <Dialog open={editOpen} onOpenChange={setEditOpen}>
                <DialogContent className="sm:max-w-2xl">
                    <DialogHeader>
                        <DialogTitle>Advanced journey JSON</DialogTitle>
                        <DialogDescription>
                            Applies advanced definition fields to the current draft. Save Draft then Validate before
                            publishing; persisted validation stays on the server revision.
                        </DialogDescription>
                    </DialogHeader>
                    <form onSubmit={saveEdit} className="space-y-4">
                        <Field label="Name" htmlFor="edit-journey-name" error={fieldMessage(editError, 'name')}>
                            <Input
                                id="edit-journey-name"
                                value={editName}
                                onChange={(event) => setEditName(event.target.value)}
                                maxLength={200}
                                required
                            />
                        </Field>
                        <Field
                            label="Description (optional)"
                            htmlFor="edit-journey-description"
                            error={fieldMessage(editError, 'description')}
                        >
                            <Input
                                id="edit-journey-description"
                                value={editDescription}
                                onChange={(event) => setEditDescription(event.target.value)}
                            />
                        </Field>
                        <Field
                            label="Re-entry policy"
                            htmlFor="edit-journey-reentry"
                            error={fieldMessage(editError, 'reentry_policy')}
                        >
                            <Select id="edit-journey-reentry" value={editReentry} onValueChange={(value) => setEditReentry(value ?? '')}>
                                <SelectTrigger className="w-full">
                                    <SelectValue />
                                </SelectTrigger>
                                <SelectContent>
                                    <SelectItem value="never">never</SelectItem>
                                    <SelectItem value="after_completion">after_completion</SelectItem>
                                    <SelectItem value="always">always</SelectItem>
                                </SelectContent>
                            </Select>
                        </Field>
                        <Field
                            label="Definition (JSON) — draft fields"
                            htmlFor="edit-journey-definition"
                            error={editDefError ?? fieldMessage(editError, 'nodes')}
                        >
                            <JsonEditor
                                id="edit-journey-definition"
                                value={editDefText}
                                onChange={setEditDefText}
                                rows={14}
                            />
                        </Field>
                        <ProblemAlert error={editError} />
                        <DialogFooter>
                            <Button type="button" variant="outline" onClick={() => setEditOpen(false)}>
                                Cancel
                            </Button>
                            <Button type="submit" disabled={!editName.trim()}>
                                Apply to draft
                            </Button>
                        </DialogFooter>
                    </form>
                </DialogContent>
            </Dialog>

            <Dialog open={pauseOpen} onOpenChange={setPauseOpen}>
                <DialogContent>
                    <DialogHeader>
                        <DialogTitle>Pause journey</DialogTitle>
                        <DialogDescription>
                            Pausing stops new entries and timer progression. Optionally cancel all open runs now.
                        </DialogDescription>
                    </DialogHeader>
                    <FieldRoot orientation="horizontal" className="items-center gap-2">
                        <Checkbox
                            id="pause-cancel-runs"
                            checked={pauseCancelRuns}
                            onCheckedChange={(checked) => setPauseCancelRuns(checked === true)}
                        />
                        <FieldLabel htmlFor="pause-cancel-runs">Cancel open runs</FieldLabel>
                    </FieldRoot>
                    <ProblemAlert error={pauseError} />
                    <DialogFooter>
                        <Button
                            type="button"
                            variant="outline"
                            onClick={() => setPauseOpen(false)}
                            disabled={pauseBusy}
                        >
                            Cancel
                        </Button>
                        <Button type="button" variant="destructive" disabled={pauseBusy} onClick={() => void pause()}>
                            {pauseBusy ? 'Pausing…' : 'Pause journey'}
                        </Button>
                    </DialogFooter>
                </DialogContent>
            </Dialog>

            <Dialog open={triggerOpen} onOpenChange={setTriggerOpen}>
                <DialogContent>
                    <DialogHeader>
                        <DialogTitle>Trigger journey</DialogTitle>
                        <DialogDescription>
                            Starts a run for one profile. Entry conditions and re-entry policy still apply.
                        </DialogDescription>
                    </DialogHeader>
                    <form onSubmit={trigger} className="space-y-4">
                        <Field label="user_id" htmlFor="trigger-user-id" error={fieldMessage(triggerError, 'user_id')}>
                            <Input
                                id="trigger-user-id"
                                value={triggerUserId}
                                onChange={(event) => setTriggerUserId(event.target.value)}
                                placeholder="usr_…"
                                className="font-mono text-xs"
                                required
                            />
                        </Field>
                        <Field label="data (optional JSON)" htmlFor="trigger-data" error={triggerDataError}>
                            <JsonEditor
                                id="trigger-data"
                                value={triggerDataText}
                                onChange={setTriggerDataText}
                                rows={5}
                            />
                        </Field>
                        <ProblemAlert error={triggerError} />
                        <DialogFooter>
                            <Button
                                type="button"
                                variant="outline"
                                onClick={() => setTriggerOpen(false)}
                                disabled={triggerBusy}
                            >
                                Cancel
                            </Button>
                            <Button type="submit" disabled={triggerBusy || !triggerUserId.trim()}>
                                {triggerBusy ? 'Triggering…' : 'Trigger run'}
                            </Button>
                        </DialogFooter>
                    </form>
                </DialogContent>
            </Dialog>

            <Dialog
                open={runDetail !== null}
                onOpenChange={(open) => {
                    if (!open) setRunDetail(null);
                }}
            >
                <DialogContent className="sm:max-w-2xl">
                    <DialogHeader>
                        <DialogTitle>Run detail</DialogTitle>
                        <DialogDescription className="break-all font-mono text-xs">
                            {runDetail?.run_id}
                        </DialogDescription>
                    </DialogHeader>
                    {runDetail ? (
                        <div className="space-y-4">
                            <DefinitionList
                                items={[
                                    [
                                        'User',
                                        <Link
                                            key="user"
                                            href={`/profiles/${runDetail.user_id}`}
                                            className="font-mono text-xs underline-offset-4 hover:underline"
                                        >
                                            {runDetail.user_id}
                                        </Link>,
                                    ],
                                    ['Status', <StatusBadge key="status" value={runDetail.status} />],
                                    ['Version', runDetail.journey_version],
                                    ['Entry epoch', runDetail.entry_epoch ?? '—'],
                                    [
                                        'Current node',
                                        <span className="font-mono text-xs">{runDetail.current_node_id ?? '—'}</span>,
                                    ],
                                    ['Goal', runDetail.goal_name ?? '—'],
                                    ['End reason', runDetail.end_reason ?? '—'],
                                    ['Waiting on', waitingText(runDetail) ?? '—'],
                                    ['Started', <Ts key="started" value={runDetail.started_at} />],
                                    ['Ended', <Ts key="ended" value={runDetail.ended_at} />],
                                    ['Updated', <Ts key="updated" value={runDetail.updated_at} />],
                                ]}
                            />
                            {runDetail.waiting_on ? (
                                <JsonView value={runDetail.waiting_on} label="Waiting state (JSON)" />
                            ) : null}
                            <JsonView value={runDetail.context ?? {}} label="Context (JSON)" />
                        </div>
                    ) : null}
                    <DialogFooter>
                        <Button type="button" variant="outline" onClick={() => setRunDetail(null)}>
                            Close
                        </Button>
                    </DialogFooter>
                </DialogContent>
            </Dialog>

            <ConfirmDialog
                open={discardOpen}
                onOpenChange={setDiscardOpen}
                title="Discard unsaved journey changes?"
                description="You have unsaved edits to this journey revision. Leaving now discards those edits; the last saved revision stays intact."
                confirmLabel="Discard Changes"
                cancelLabel="Keep Editing"
                onConfirm={() => {
                    setDiscardOpen(false);
                    allowLeaveRef.current = true;
                    const target = pendingUrlRef.current;
                    pendingUrlRef.current = null;
                    router.visit(target ?? '/journeys', {
                        onFinish: () => {
                            allowLeaveRef.current = false;
                        },
                    });
                }}
            />
        </DashboardLayout>
    );
}
