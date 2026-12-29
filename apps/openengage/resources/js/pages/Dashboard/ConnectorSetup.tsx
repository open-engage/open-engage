import * as React from 'react';

import { Head, Link, router } from '@inertiajs/react';
import { ArrowLeftIcon, ArrowRightIcon, CheckCircleIcon, WarningCircleIcon } from '@phosphor-icons/react';

import DashboardLayout from '../../layouts/DashboardLayout';
import { apiPatch, apiPost, type ApiErrorInfo, type ApiResult } from '../../lib/api';
import {
    accountSummary,
    connectorSetupStepDone,
    fallbackManifest,
    flowKindLabel,
    normalizeList,
    parseEventMappingRows,
    parseFieldMappingRows,
    rowsToEventMappings,
    rowsToStringMap,
    segmentOptionIsSelectable,
    segmentOptionLabel,
    targetSummary,
    type ConnectorConnection,
    type ConnectorFlow,
    type ConnectorManifest,
    type FlowKind,
    type MappingRow,
    type SegmentOption,
} from '../../lib/connectors';
import { usePermissions } from '../../lib/session';
import { toast } from '../../lib/toast';
import type { SessionInfo } from '../../lib/types';
import { Field, ProblemAlert } from '../../components/forms';
import { DefinitionList, PageHeader } from '../../components/shared';
import { Button } from '../../components/ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../../components/ui/card';
import { Checkbox } from '../../components/ui/checkbox';
import { Input } from '../../components/ui/input';
import { Textarea } from '../../components/ui/textarea';

interface Props {
    provider: string;
    manifest?: ConnectorManifest | null;
    connection?: ConnectorConnection | null;
    flow?: ConnectorFlow | null;
    initial_connection?: ConnectorConnection | null;
    initial_flow?: ConnectorFlow | null;
    connections?: { data?: ConnectorConnection[] } | ConnectorConnection[];
    segments?: { data?: SegmentOption[] } | SegmentOption[];
    manifests?: ConnectorManifest[];
    catalog?: { data?: ConnectorManifest[] } | ConnectorManifest[];
    env?: Record<string, boolean>;
    oauth_start_url?: string | null;
    oauth_error?: string | null;
    segment_id?: string | null;
    connections_unavailable?: boolean;
    segments_unavailable?: boolean;
    flow_unavailable?: boolean;
    session?: SessionInfo;
}

interface FlowTestData {
    ok?: boolean;
    latency_ms?: number;
    detail?: string;
    flow?: ConnectorFlow;
}

interface TestResult {
    ok: boolean;
    detail: string;
    latency_ms?: number;
}

const SELECT_CLASS = 'h-9 w-full rounded-md border border-input bg-background px-3 text-sm text-foreground';
const STEP_LABELS = ['Connect', 'Target', 'Map & test', 'Review'];
const FLOW_KINDS: FlowKind[] = ['audience_sync', 'event_forward', 'record_sync', 'notification'];
const IDENTIFIERS: Array<{ key: string; label: string }> = [
    { key: 'email', label: 'Email (SHA-256)' },
    { key: 'phone', label: 'Phone (SHA-256)' },
    { key: 'external_id', label: 'External ID (SHA-256)' },
];
const LIFECYCLE_EVENTS = [
    'journey.entered',
    'journey.completed',
    'journey.exited',
    'message.sent',
    'message.delivered',
    'message.bounced',
    'message.failed',
];

function strVal(obj: Record<string, unknown>, key: string): string {
    const value = obj[key];
    if (typeof value === 'string') return value;
    if (value === null || value === undefined) return '';
    return String(value);
}

function parseIdentifierPriority(value: unknown): string[] {
    if (!Array.isArray(value)) return ['email', 'phone'];
    const allowed = new Set(IDENTIFIERS.map((entry) => entry.key));
    const parsed = value.filter((entry): entry is string => typeof entry === 'string' && allowed.has(entry));
    return parsed.length > 0 ? parsed : ['email', 'phone'];
}

function defaultTargetFor(
    providerId: string,
    kind: FlowKind,
    conn: ConnectorConnection | null,
): Record<string, unknown> {
    const config = conn?.public_config ?? {};
    const fromConfig = (key: string): string => {
        const value = config[key];
        return typeof value === 'string' ? value : '';
    };
    const base: Record<string, unknown> = {
        identifier_priority: ['email', 'phone'],
        remove_on_exit: true,
        remove_on_erasure: true,
    };
    if (kind === 'audience_sync') {
        if (providerId === 'meta') {
            return { ...base, graph_api_version: fromConfig('graph_api_version') || 'v25.0' };
        }
        if (providerId === 'google_ads') {
            return {
                ...base,
                customer_id: fromConfig('customer_id'),
                membership_life_span: 30,
            };
        }
        if (providerId === 'tiktok') {
            return { ...base, advertiser_id: fromConfig('advertiser_id'), calculate_type: 'EMAIL_SHA256' };
        }
        if (providerId === 'mailchimp') {
            return { ...base, status_on_add: 'subscribed', unsubscribe_on_remove: true };
        }
    }
    if (kind === 'event_forward') {
        if (providerId === 'meta') {
            return { ...base, action_source: 'website', graph_api_version: fromConfig('graph_api_version') || 'v25.0' };
        }
        if (providerId === 'google_analytics') {
            return { ...base, measurement_id: fromConfig('measurement_id') };
        }
        if (providerId === 'tiktok') {
            return { ...base, pixel_code: fromConfig('pixel_code') };
        }
    }
    if (kind === 'record_sync') {
        return { ...base, id_property: 'email' };
    }
    if (kind === 'notification') {
        return {
            text_template: 'Open-Engage alert: {{event_type}} for user {{user_id}}',
            event_types: ['journey.entered'],
        };
    }
    return base;
}

function apiErrorText(error: ApiErrorInfo | null): string {
    return error?.detail || error?.title || 'Request failed';
}

export default function ConnectorSetup(props: Props) {
    const { canManage, csrf } = usePermissions();

    const initialConn = props.connection ?? props.initial_connection ?? null;
    const initialFlow = props.flow ?? props.initial_flow ?? null;

    const manifestsList = normalizeList<ConnectorManifest>(props.manifests);
    const catalogList = normalizeList<ConnectorManifest>(props.catalog);
    const allManifests = manifestsList.length > 0 ? manifestsList : catalogList;
    const manifest: ConnectorManifest =
        props.manifest && props.manifest.id
            ? props.manifest
            : (allManifests.find((m) => m.id === (initialConn?.provider ?? props.provider)) ??
              fallbackManifest(initialConn?.provider ?? props.provider ?? 'meta'));

    const segmentsList = React.useMemo(() => normalizeList<SegmentOption>(props.segments), [props.segments]);
    const connOptions = React.useMemo(() => {
        const listed = normalizeList<ConnectorConnection>(props.connections).filter((c) => c.provider === manifest.id);
        if (listed.length > 0) return listed;
        return initialConn && initialConn.provider === manifest.id ? [initialConn] : [];
    }, [props.connections, manifest.id, initialConn]);

    const initialKind: FlowKind = FLOW_KINDS.includes(initialFlow?.kind as FlowKind)
        ? (initialFlow?.kind as FlowKind)
        : (manifest.capabilities[0]?.kind ?? 'audience_sync');
    const initialTarget: Record<string, unknown> =
        initialFlow?.target && typeof initialFlow.target === 'object' && !Array.isArray(initialFlow.target)
            ? { ...defaultTargetFor(manifest.id, initialKind, initialConn), ...initialFlow.target }
            : defaultTargetFor(manifest.id, initialKind, initialConn);

    const [conn, setConn] = React.useState<ConnectorConnection | null>(initialConn);
    const [flow, setFlow] = React.useState<ConnectorFlow | null>(initialFlow);
    const [step, setStep] = React.useState<number>(() =>
        initialFlow ? (initialFlow.tested_ok ? 4 : 3) : initialConn ? 2 : 1,
    );
    const [maxReachedStep, setMaxReachedStep] = React.useState<number>(() =>
        initialFlow ? (initialFlow.tested_ok ? 4 : 3) : initialConn ? 2 : 1,
    );
    const [kind, setKind] = React.useState<FlowKind>(initialKind);
    const [segmentId, setSegmentId] = React.useState<string>(
        initialFlow?.segment_id ?? props.segment_id ?? '',
    );
    const [target, setTarget] = React.useState<Record<string, unknown>>(initialTarget);
    const [dirtyTarget, setDirtyTarget] = React.useState(false);
    const [flowName, setFlowName] = React.useState<string>(initialFlow?.name ?? '');
    const [stepError, setStepError] = React.useState<string | null>(null);
    const [fieldError, setFieldError] = React.useState<ApiErrorInfo | null>(null);
    const [activateNeedsTest, setActivateNeedsTest] = React.useState(false);
    const [busy, setBusy] = React.useState<string | null>(null);
    const [testResult, setTestResult] = React.useState<TestResult | null>(null);
    const [activated, setActivated] = React.useState(false);
    const [backfillWarning, setBackfillWarning] = React.useState<string | null>(null);
    const [backfillQueued, setBackfillQueued] = React.useState<boolean | null>(null);
    const [backfillNow, setBackfillNow] = React.useState<boolean>(
        initialKind === 'audience_sync' || initialKind === 'record_sync',
    );

    const [formName, setFormName] = React.useState('');
    const [credentialsForm, setCredentialsForm] = React.useState<Record<string, string>>({});
    const [publicConfigForm, setPublicConfigForm] = React.useState<Record<string, string>>(() => {
        const initial: Record<string, string> = {};
        const config = initialConn?.public_config ?? {};
        for (const field of manifest.config_fields) {
            const value = config[field.key];
            initial[field.key] = typeof value === 'string' ? value : value != null ? String(value) : '';
        }
        return initial;
    });
    const [selectedExistingId, setSelectedExistingId] = React.useState<string>(initialConn?.connection_id ?? '');

    const [identifierPriority, setIdentifierPriority] = React.useState<string[]>(() =>
        parseIdentifierPriority(initialTarget.identifier_priority),
    );
    const [eventRows, setEventRows] = React.useState<MappingRow[]>(() => parseEventMappingRows(initialTarget));
    const [paramRows, setParamRows] = React.useState<MappingRow[]>(() => parseFieldMappingRows(initialTarget.param_mapping));
    const [hubspotFieldRows, setHubspotFieldRows] = React.useState<MappingRow[]>(() =>
        parseFieldMappingRows(initialTarget.field_mappings),
    );
    const [hubspotDefaultRows, setHubspotDefaultRows] = React.useState<MappingRow[]>(() =>
        parseFieldMappingRows(initialTarget.default_properties),
    );
    const [mailchimpMergeRows, setMailchimpMergeRows] = React.useState<MappingRow[]>(() =>
        parseFieldMappingRows(initialTarget.merge_fields),
    );
    const [slackEventTypes, setSlackEventTypes] = React.useState<string[]>(() => {
        const value = initialTarget.event_types;
        return Array.isArray(value) && value.length > 0
            ? value.filter((entry): entry is string => typeof entry === 'string')
            : ['journey.entered'];
    });

    const flowId = flow?.flow_id ?? null;
    const needsSegment = kind === 'audience_sync' || kind === 'record_sync';
    const selectedSegment = segmentsList.find((s) => s.segment_id === segmentId);
    const oauthEnvKey =
        manifest.id === 'meta' ? 'meta_oauth' : manifest.id === 'google_ads' ? 'google_oauth' : manifest.id === 'tiktok' ? 'tiktok_oauth' : '';
    const oauthConfigured = Boolean(manifest.oauth_configured || (oauthEnvKey && props.env?.[oauthEnvKey]));
    const oauthStartUrl =
        props.oauth_start_url ?? (manifest.supports_oauth && oauthConfigured ? `/v1/connectors/oauth/${manifest.id}/start` : null);

    function segmentById(id: string): SegmentOption | undefined {
        return segmentsList.find((s) => s.segment_id === id);
    }

    function resolvedFlowName(segId?: string, kindArg?: FlowKind): string {
        if (flowName.trim()) return flowName.trim().slice(0, 200);
        const seg = segmentById(segId ?? segmentId);
        const prefix = seg ? `${seg.name} → ` : '';
        return `${prefix}${manifest.name} ${flowKindLabel(kindArg ?? kind)}`.slice(0, 200);
    }

    function markDirty() {
        setDirtyTarget(true);
    }

    function setT(key: string, value: unknown) {
        setTarget((prev) => ({ ...prev, [key]: value }));
        markDirty();
    }

    function unsetT(key: string) {
        setTarget((prev) => {
            const next = { ...prev };
            delete next[key];
            return next;
        });
        markDirty();
    }

    function updateKind(nextKind: FlowKind) {
        if (flow?.flow_id && flow.kind !== nextKind) return;
        setKind(nextKind);
        setTarget((prev) => ({ ...defaultTargetFor(manifest.id, nextKind, conn), ...prev }));
        markDirty();
        setStepError(null);
    }

    function updateIdentifierPriority(next: string[]) {
        setIdentifierPriority(next);
        setTarget((prev) => ({ ...prev, identifier_priority: next }));
        markDirty();
    }

    function updateEventRows(next: MappingRow[]) {
        setEventRows(next);
        const mapped = rowsToEventMappings(next);
        setTarget((prev) => ({ ...prev, event_mappings: mapped.event_mappings, event_names: mapped.event_names }));
        markDirty();
    }

    function updateStringRows(
        setRows: React.Dispatch<React.SetStateAction<MappingRow[]>>,
        next: MappingRow[],
        targetKey: string,
    ) {
        setRows(next);
        setTarget((prev) => ({ ...prev, [targetKey]: rowsToStringMap(next) }));
        markDirty();
    }

    async function saveDraft(opts?: {
        target?: Record<string, unknown>;
        segmentId?: string;
        kind?: FlowKind;
        flowName?: string;
    }): Promise<ConnectorFlow | null> {
        const effKind = opts?.kind ?? kind;
        const effSegmentId = opts?.segmentId ?? segmentId;
        const effTarget = opts?.target ?? target;
        const effNeedsSegment = effKind === 'audience_sync' || effKind === 'record_sync';
        setStepError(null);
        setFieldError(null);
        if (!conn) {
            setStepError('Connect an account first (Step 1).');
            return null;
        }
        const effSegment = segmentsList.find((seg) => seg.segment_id === effSegmentId);
        if (effNeedsSegment && !effSegmentId) {
            setStepError('Choose a completed audience for this sync.');
            return null;
        }
        if (effSegmentId && effSegment && !segmentOptionIsSelectable(effSegment)) {
            setStepError('This audience is still building or failed. Choose a completed audience that is ready.');
            return null;
        }
        if (effKind === 'notification' && !strVal(effTarget, 'channel').trim()) {
            setStepError('Channel is required for notifications');
            return null;
        }
        if (manifest.id === 'mailchimp' && effKind === 'audience_sync' && !strVal(effTarget, 'list_id').trim()) {
            setStepError('Mailchimp audience / list ID is required');
            return null;
        }
        const name = (opts?.flowName ?? flowName).trim() || resolvedFlowName(effSegmentId, effKind);
        const segValue =
            effKind === 'notification' ? effSegmentId || null : effNeedsSegment ? effSegmentId : null;
        const cleanTarget: Record<string, unknown> = { ...effTarget };
        let res: ApiResult<ConnectorFlow>;
        if (flowId) {
            res = await apiPatch<ConnectorFlow>(`/v1/connectors/flows/${flowId}`, {
                name,
                segment_id: segValue,
                target: cleanTarget,
            }, { csrf, quiet: true });
        } else {
            res = await apiPost<ConnectorFlow>('/v1/connectors/flows', {
                connection_id: conn.connection_id,
                name,
                kind: effKind,
                segment_id: segValue,
                target: cleanTarget,
            }, { csrf, quiet: true });
        }
        if (!res.ok || !res.data) {
            setStepError(apiErrorText(res.error));
            setFieldError(res.error);
            return null;
        }
        setFlow(res.data);
        if (res.data.name) setFlowName(res.data.name);
        setDirtyTarget(false);
        setMaxReachedStep((prev) => Math.max(prev, 3));
        return res.data;
    }

    async function runTest(sendTestEvent: boolean, targetArg?: Record<string, unknown>): Promise<{ ok: boolean; detail: string; flow: ConnectorFlow | null } | null> {
        const saved = await saveDraft(targetArg ? { target: targetArg } : undefined);
        if (!saved) return null;
        const res = await apiPost<FlowTestData>(
            `/v1/connectors/flows/${saved.flow_id}/test`,
            sendTestEvent ? { send_test_event: true } : {},
            { csrf, quiet: true },
        );
        if (!res.ok) {
            const detail = apiErrorText(res.error);
            setTestResult({ ok: false, detail });
            setStepError(detail);
            return { ok: false, detail, flow: saved };
        }
        const data = res.data;
        const ok = Boolean(data?.ok);
        const detail = data?.detail ?? (ok ? 'Test passed.' : 'Test failed.');
        setTestResult({ ok, detail, latency_ms: data?.latency_ms });
        if (data?.flow) {
            setFlow(data.flow);
        }
        setDirtyTarget(false);
        return { ok, detail, flow: data?.flow ?? saved };
    }

    async function submitConnection() {
        setStepError(null);
        setFieldError(null);
        const missing: string[] = [];
        for (const field of [...manifest.config_fields, ...manifest.auth_fields]) {
            if (field.required !== true) continue;
            const source = manifest.auth_fields.includes(field) ? credentialsForm : publicConfigForm;
            if (!(source[field.key] ?? '').trim()) missing.push(field.label);
        }
        if (manifest.id === 'google_ads' && !(credentialsForm.refresh_token ?? '').trim() && !(credentialsForm.access_token ?? '').trim()) {
            missing.push('refresh_token or access_token');
        }
        if (missing.length > 0) {
            setStepError(`Please fill in: ${[...new Set(missing)].join(', ')}`);
            return;
        }
        const credentials: Record<string, string> = {};
        for (const [key, value] of Object.entries(credentialsForm)) {
            if (value.trim()) credentials[key] = value;
        }
        const publicConfig: Record<string, string> = {};
        for (const [key, value] of Object.entries(publicConfigForm)) {
            if (value.trim()) publicConfig[key] = value;
        }
        const authType =
            manifest.id === 'hubspot' || manifest.id === 'mailchimp' || manifest.id === 'google_analytics'
                ? 'api_key'
                : 'token';
        const defaultName = `${manifest.name} production`;
        setBusy('connect');
        const res = await apiPost<ConnectorConnection>('/v1/connectors/connections', {
            provider: manifest.id,
            name: formName.trim() || defaultName,
            auth_type: authType,
            credentials,
            public_config: publicConfig,
        }, { csrf, quiet: true });
        setBusy(null);
        if (!res.ok || !res.data) {
            setStepError(apiErrorText(res.error));
            setFieldError(res.error);
            return;
        }
        setConn(res.data);
        setSelectedExistingId(res.data.connection_id);
        setCredentialsForm({});
        setTarget((prev) => ({ ...defaultTargetFor(manifest.id, kind, res.data), ...prev }));
        setMaxReachedStep((prev) => Math.max(prev, 2));
        setStep(2);
        toast.success('Connection saved.');
    }

    async function submitStep2() {
        setBusy('save');
        const saved = await saveDraft();
        setBusy(null);
        if (!saved) return;
        setMaxReachedStep((prev) => Math.max(prev, 3));
        setStep(3);
    }

    async function handleActivate() {
        setStepError(null);
        setActivateNeedsTest(false);
        setBusy('activate');
        let currentFlow: ConnectorFlow | null = flow;
        if (!currentFlow || dirtyTarget || !currentFlow.tested_ok) {
            const tested = await runTest(false, target);
            if (!tested?.ok) {
                setBusy(null);
                return;
            }
            currentFlow = tested.flow ?? currentFlow;
        }
        if (!currentFlow) {
            setBusy(null);
            return;
        }
        const res = await apiPatch<ConnectorFlow>(`/v1/connectors/flows/${currentFlow.flow_id}`, { status: 'active' }, { csrf, quiet: true });
        if (!res.ok) {
            setBusy(null);
            if (res.error?.code === 'flow_test_required') {
                setStepError('Run flow test with current settings first.');
                setActivateNeedsTest(true);
            } else {
                setStepError(apiErrorText(res.error));
                setFieldError(res.error);
            }
            return;
        }
        if (res.data) setFlow(res.data);
        let warning: string | null = null;
        let queued: boolean | null = null;
        if (backfillNow && needsSegment && segmentId) {
            const syncRes = await apiPost(`/v1/connectors/flows/${currentFlow.flow_id}/sync`, {}, { csrf, quiet: true });
            queued = syncRes.ok;
            if (!syncRes.ok) {
                warning = `Flow is active, but the initial sync could not be queued: ${apiErrorText(syncRes.error)}`;
            }
        }
        setBusy(null);
        setBackfillWarning(warning);
        setBackfillQueued(queued);
        setActivated(true);
        toast.success('Flow activated. Check Sync runs for provider acceptance.');
    }

    async function handleSavePaused() {
        setBusy('paused');
        const saved = await saveDraft();
        if (!saved) {
            setBusy(null);
            return;
        }
        const res = await apiPatch<ConnectorFlow>(`/v1/connectors/flows/${saved.flow_id}`, { status: 'paused' }, { csrf, quiet: true });
        setBusy(null);
        if (!res.ok) {
            setStepError(apiErrorText(res.error));
            setFieldError(res.error);
            return;
        }
        toast.success('Flow saved as paused. It will not sync until tested and activated.');
        router.visit('/integrations?tab=flows');
    }

    function goToStep(next: number) {
        if (next <= maxReachedStep) {
            setStep(next);
        }
    }

    function samplePreview(): Record<string, unknown> {
        const t = target;
        if (manifest.id === 'meta' && kind === 'audience_sync') {
            return {
                schema: 'EMAIL_SHA256',
                data: [['9b431636bd16…']],
                custom_audience_id: strVal(t, 'audience_id') || '<created on first sync>',
            };
        }
        if (manifest.id === 'meta' && kind === 'event_forward') {
            return {
                data: [
                    {
                        event_name: 'Purchase',
                        event_id: 'oe_test_once_…',
                        action_source: strVal(t, 'action_source') || 'website',
                        user_data: { em: ['9b431636…'] },
                        custom_data: { value: 1, currency: 'USD' },
                    },
                ],
            };
        }
        if (manifest.id === 'google_ads') {
            return {
                customer_id: '<from connection>',
                user_list_resource_name: strVal(t, 'user_list_resource_name') || '<created on first sync>',
                users: [{ hashed_email: '9b431636…' }],
            };
        }
        if (manifest.id === 'tiktok' && kind === 'audience_sync') {
            return {
                calculate_type: strVal(t, 'calculate_type') || 'EMAIL_SHA256',
                file_lines: ['9b431636…'],
                advertiser_id: strVal(t, 'advertiser_id') || '<from connection>',
            };
        }
        if (manifest.id === 'tiktok' && kind === 'event_forward') {
            return {
                pixel_code: strVal(t, 'pixel_code') || '<from connection>',
                event: 'PlaceAnOrder',
                event_id: 'oe_…',
                context: { user: { email: '9b431636…' } },
            };
        }
        if (manifest.id === 'google_analytics') {
            return {
                client_id: '123456789.1234567890',
                events: [{ name: 'purchase', params: { value: 1, currency: 'USD' } }],
            };
        }
        if (manifest.id === 'hubspot') {
            return { properties: { firstname: '<from profile field>', email: '<from vault>' } };
        }
        if (manifest.id === 'mailchimp') {
            return {
                email_address: '<from vault>',
                status: strVal(t, 'status_on_add') || 'subscribed',
                merge_fields: { FNAME: '<from profile field>' },
            };
        }
        if (manifest.id === 'slack') {
            return {
                channel: strVal(t, 'channel') || '#alerts',
                text: 'Open-Engage alert: journey.entered for user …',
            };
        }
        return { event: 'example', user: { email: '9b431636…' } };
    }

    const renderTextField = (
        key: string,
        label: string,
        placeholder?: string,
        help?: string,
        type: 'text' | 'number' = 'text',
    ) => (
        <Field label={label} htmlFor={`target-${key}`} hint={help}>
            <Input
                id={`target-${key}`}
                type={type}
                value={strVal(target, key)}
                placeholder={placeholder}
                onChange={(e) => setT(key, type === 'number' ? (e.target.value === '' ? '' : Number(e.target.value)) : e.target.value)}
            />
        </Field>
    );

    const renderMappingRows = (
        rows: MappingRow[],
        onRows: (rows: MappingRow[]) => void,
        fromLabel: string,
        toLabel: string,
        addLabel: string,
    ) => (
        <div className="space-y-2">
            <div className="grid grid-cols-[1fr_1fr_auto] gap-2 text-xs font-medium text-muted-foreground">
                <span>{fromLabel}</span>
                <span>{toLabel}</span>
                <span />
            </div>
            {rows.map((row, index) => (
                <div key={index} className="grid grid-cols-[1fr_1fr_auto] items-center gap-2">
                    <Input
                        aria-label={`${fromLabel} ${index + 1}`}
                        value={row.from}
                        onChange={(e) => onRows(rows.map((r, i) => (i === index ? { ...r, from: e.target.value } : r)))}
                    />
                    <Input
                        aria-label={`${toLabel} ${index + 1}`}
                        value={row.to}
                        onChange={(e) => onRows(rows.map((r, i) => (i === index ? { ...r, to: e.target.value } : r)))}
                    />
                    <Button
                        type="button"
                        size="xs"
                        variant="outline"
                        onClick={() => onRows(rows.filter((_, i) => i !== index))}
                    >
                        Remove
                    </Button>
                </div>
            ))}
            <Button type="button" size="sm" variant="outline" onClick={() => onRows([...rows, { from: '', to: '' }])}>
                {addLabel}
            </Button>
        </div>
    );

    const onSlackEventToggle = (eventType: string) => {
        const next = slackEventTypes.includes(eventType)
            ? slackEventTypes.filter((entry) => entry !== eventType)
            : [...slackEventTypes, eventType];
        setSlackEventTypes(next);
        setT('event_types', next);
    };

    const configPlaceholder = (key: string): string | undefined => {
        const value = conn?.public_config?.[key];
        return typeof value === 'string' && value ? value : undefined;
    };

    return (
        <DashboardLayout>
            <Head title={`Connect ${manifest.name} — Open-Engage`} />
            <Link href="/integrations" className="text-sm text-muted-foreground hover:text-foreground">
                ← Marketplace
            </Link>
            <PageHeader
                title={initialFlow ? `Configure ${manifest.name}` : `Connect ${manifest.name}`}
                description="Connect an account, pick a target, test safely, then activate."
            />

            {props.oauth_error ? (
                <div className="mb-4 border border-border bg-warning-tint px-4 py-3 text-sm text-on-warning-tint" role="alert">
                    OAuth connection could not be completed: {props.oauth_error}
                </div>
            ) : null}

            {props.connections_unavailable || props.flow_unavailable || props.segments_unavailable ? (
                <div
                    role="alert"
                    className="mb-4 flex flex-wrap items-center gap-3 border border-border bg-warning-tint px-4 py-3 text-sm text-on-warning-tint"
                >
                    <span className="min-w-0 flex-1">
                        Some setup data could not be read
                        {props.connections_unavailable ? ' (connections)' : ''}
                        {props.flow_unavailable ? ' (flow)' : ''}
                        {props.segments_unavailable ? ' (audiences)' : ''}.
                        This is not the same as having no accounts or audiences.
                    </span>
                    <Button type="button" variant="outline" size="sm" onClick={() => router.reload()}>
                        Retry
                    </Button>
                </div>
            ) : null}

            {!canManage ? (
                <div className="mb-4 flex items-start gap-2 border border-border bg-warning-tint px-4 py-3 text-sm text-on-warning-tint" role="status">
                    <WarningCircleIcon aria-hidden="true" className="mt-0.5 shrink-0" />
                    <span>You can view this setup, but connecting and activating requires a workspace administrator.</span>
                </div>
            ) : null}

            <div className="mb-5 flex flex-wrap gap-2" role="list" aria-label="Setup steps">
                {STEP_LABELS.map((label, index) => {
                    const n = index + 1;
                    const isActive = step === n;
                    const isDone = connectorSetupStepDone(n, {
                        hasConnection: Boolean(conn),
                        hasFlow: Boolean(flow?.flow_id),
                        flowTested: Boolean(flow?.tested_ok && !dirtyTarget),
                        activated,
                        flowActive: flow?.status === 'active',
                    });
                    return (
                        <button
                            key={label}
                            type="button"
                            role="listitem"
                            disabled={n > maxReachedStep}
                            onClick={() => goToStep(n)}
                            className={
                                isActive
                                    ? 'inline-flex items-center gap-1.5 border border-primary bg-primary-tint px-3 py-1.5 text-sm font-medium text-on-primary-tint'
                                    : isDone
                                      ? 'inline-flex items-center gap-1.5 border border-border px-3 py-1.5 text-sm text-foreground hover:bg-muted/40'
                                      : 'inline-flex items-center gap-1.5 border border-border px-3 py-1.5 text-sm text-muted-foreground disabled:opacity-60'
                            }
                        >
                            {isDone ? <CheckCircleIcon aria-hidden="true" className="size-4" /> : null}
                            {n}. {label}
                        </button>
                    );
                })}
            </div>

            {activated ? (
                <Card>
                    <CardContent className="space-y-4 py-8 text-center">
                        <CheckCircleIcon aria-hidden="true" className="mx-auto size-10 text-success" />
                        <h2 className="text-xl font-semibold">Flow activated</h2>
                        <p className="text-sm text-muted-foreground">
                            The flow is live. Changes will be queued to {manifest.name}; nothing is confirmed delivered
                            until a Sync run is accepted by the provider.
                        </p>
                        {backfillWarning ? (
                            <p className="border border-border bg-warning-tint px-3 py-2 text-sm text-on-warning-tint">{backfillWarning}</p>
                        ) : backfillQueued === true ? (
                            <p className="border border-border bg-muted/40 px-3 py-2 text-sm text-muted-foreground" role="status">
                                Initial segment sync was queued. Open Sync runs to see provider acceptance.
                            </p>
                        ) : backfillNow && needsSegment ? (
                            <p className="border border-border bg-muted/40 px-3 py-2 text-sm text-muted-foreground" role="status">
                                No initial sync was queued. Use Sync now when you are ready.
                            </p>
                        ) : null}
                        <div className="flex flex-wrap justify-center gap-2">
                            <Button render={<Link href="/integrations/sync-runs" />}>View sync runs</Button>
                            <Button variant="outline" render={<Link href="/integrations" />}>
                                Back to Marketplace
                            </Button>
                        </div>
                    </CardContent>
                </Card>
            ) : step === 1 ? (
                <div className="space-y-4">
                    {conn ? (
                        <Card>
                            <CardContent className="space-y-3 py-4 text-sm">
                                <p>
                                    Connected as <strong>{conn.name}</strong>
                                    <span className="text-muted-foreground"> · {accountSummary(conn)}</span>
                                </p>
                                <div className="flex flex-wrap gap-2">
                                    <Button
                                        type="button"
                                        onClick={() => {
                                            setMaxReachedStep((prev) => Math.max(prev, 2));
                                            setStep(2);
                                        }}
                                    >
                                        Continue to target <ArrowRightIcon aria-hidden="true" />
                                    </Button>
                                    <Button
                                        type="button"
                                        variant="outline"
                                        onClick={() => {
                                            setConn(null);
                                            setCredentialsForm({});
                                        }}
                                    >
                                        Use a different account
                                    </Button>
                                </div>
                            </CardContent>
                        </Card>
                    ) : (
                        <>
                            {connOptions.length > 0 ? (
                                <Card>
                                    <CardHeader>
                                        <CardTitle>Use an existing connection</CardTitle>
                                        <CardDescription>Reuse an account you already connected.</CardDescription>
                                    </CardHeader>
                                    <CardContent className="space-y-3">
                                        {connOptions.map((existing) => (
                                            <label key={existing.connection_id} className="flex cursor-pointer items-center gap-2 border border-border px-3 py-2 text-sm">
                                                <input
                                                    type="radio"
                                                    name="existing-connection"
                                                    checked={selectedExistingId === existing.connection_id}
                                                    onChange={() => setSelectedExistingId(existing.connection_id)}
                                                />
                                                <span className="font-medium">{existing.name}</span>
                                                <span className="text-muted-foreground">{existing.status}</span>
                                            </label>
                                        ))}
                                        <Button
                                            type="button"
                                            disabled={!selectedExistingId}
                                            onClick={() => {
                                                const found = connOptions.find((c) => c.connection_id === selectedExistingId);
                                                if (!found) return;
                                                setConn(found);
                                                setTarget((prev) => ({ ...defaultTargetFor(manifest.id, kind, found), ...prev }));
                                                setMaxReachedStep((prev) => Math.max(prev, 2));
                                                setStep(2);
                                            }}
                                        >
                                            Use selected connection
                                        </Button>
                                    </CardContent>
                                </Card>
                            ) : null}

                            {manifest.supports_oauth ? (
                                <Card>
                                    <CardHeader>
                                        <CardTitle>Connect with {manifest.name}</CardTitle>
                                        <CardDescription>
                                            You will be redirected to {manifest.name} to authorize access, then returned here to finish setup.
                                        </CardDescription>
                                    </CardHeader>
                                    <CardContent>
                                        {oauthConfigured && oauthStartUrl ? (
                                            <Button
                                                type="button"
                                                disabled={!canManage}
                                                onClick={() => {
                                                    window.location.assign(oauthStartUrl);
                                                }}
                                            >
                                                Connect with {manifest.name}
                                            </Button>
                                        ) : (
                                            <p className="border border-border bg-muted/40 px-3 py-2 text-sm text-muted-foreground">
                                                One-click OAuth is not configured on this server (set OPENENGAGE_* app credentials in environment). You can still connect below with an access token or API key.
                                            </p>
                                        )}
                                    </CardContent>
                                </Card>
                            ) : null}

                            <Card>
                                <CardHeader>
                                    <CardTitle>{manifest.supports_oauth ? 'Or enter credentials manually' : 'Credentials'}</CardTitle>
                                    <CardDescription>Tokens are encrypted at rest and never logged or shown again.</CardDescription>
                                </CardHeader>
                                <CardContent className="space-y-4">
                                    <Field label="Connection name" htmlFor="conn-name">
                                        <Input
                                            id="conn-name"
                                            value={formName}
                                            placeholder={`${manifest.name} production`}
                                            onChange={(e) => setFormName(e.target.value)}
                                        />
                                    </Field>
                                    {manifest.config_fields.map((field) => (
                                        <Field key={field.key} label={field.label} htmlFor={`conn-config-${field.key}`} hint={field.help}>
                                            <Input
                                                id={`conn-config-${field.key}`}
                                                value={publicConfigForm[field.key] ?? ''}
                                                placeholder={field.placeholder}
                                                onChange={(e) => setPublicConfigForm((prev) => ({ ...prev, [field.key]: e.target.value }))}
                                            />
                                        </Field>
                                    ))}
                                    {manifest.auth_fields.map((field) => (
                                        <Field key={field.key} label={field.label} htmlFor={`conn-auth-${field.key}`} hint={field.help}>
                                            <Input
                                                id={`conn-auth-${field.key}`}
                                                type={field.secret === false ? 'text' : 'password'}
                                                autoComplete="off"
                                                value={credentialsForm[field.key] ?? ''}
                                                placeholder={field.placeholder}
                                                onChange={(e) => setCredentialsForm((prev) => ({ ...prev, [field.key]: e.target.value }))}
                                            />
                                        </Field>
                                    ))}
                                    {manifest.id === 'google_ads' ? (
                                        <p className="text-xs text-muted-foreground">Provide refresh_token or access_token (one is required).</p>
                                    ) : null}
                                    {stepError ? (
                                        <div className="border border-border bg-warning-tint px-3 py-2 text-sm text-on-warning-tint" role="alert">
                                            {stepError}
                                        </div>
                                    ) : null}
                                    <ProblemAlert error={fieldError} />
                                    <Button type="button" disabled={!canManage || busy === 'connect'} onClick={() => void submitConnection()}>
                                        {busy === 'connect' ? 'Saving…' : 'Save & continue'} <ArrowRightIcon aria-hidden="true" />
                                    </Button>
                                </CardContent>
                            </Card>
                        </>
                    )}
                </div>
            ) : step === 2 ? (
                <div className="space-y-4">
                    <Card>
                        <CardHeader>
                            <CardTitle>Target</CardTitle>
                            <CardDescription>Choose what kind of flow this is and where it sends data.</CardDescription>
                        </CardHeader>
                        <CardContent className="space-y-4">
                            {manifest.capabilities.length > 1 ? (
                                <div className="grid gap-2 sm:grid-cols-2">
                                    {manifest.capabilities.map((cap) => {
                                        const selectedCap = kind === cap.kind;
                                        const locked = Boolean(flow?.flow_id && flow.kind !== cap.kind);
                                        return (
                                            <button
                                                key={cap.kind}
                                                type="button"
                                                disabled={locked}
                                                onClick={() => updateKind(cap.kind)}
                                                className={
                                                    selectedCap
                                                        ? 'border border-primary bg-primary-tint/30 px-3 py-2.5 text-left ring-1 ring-primary'
                                                        : 'border border-border px-3 py-2.5 text-left hover:bg-muted/40 disabled:opacity-60'
                                                }
                                            >
                                                <span className="block text-sm font-semibold">{cap.label}</span>
                                                <span className="mt-0.5 block text-xs text-muted-foreground">{cap.description}</span>
                                                {locked ? (
                                                    <span className="mt-1 block text-xs text-muted-foreground">Flow type cannot change after creation.</span>
                                                ) : null}
                                            </button>
                                        );
                                    })}
                                </div>
                            ) : null}

                            <Field label="Flow name" htmlFor="flow-name" hint="Leave blank to auto-name from the segment and provider.">
                                <Input
                                    id="flow-name"
                                    value={flowName}
                                    placeholder={resolvedFlowName()}
                                    onChange={(e) => { setFlowName(e.target.value); markDirty(); }}
                                />
                            </Field>

                            {needsSegment ? (
                                <Field label="Audience" htmlFor="flow-segment">
                                    <select
                                        id="flow-segment"
                                        className={SELECT_CLASS}
                                        value={segmentId}
                                        onChange={(e) => { setSegmentId(e.target.value); markDirty(); }}
                                        disabled={Boolean(props.segments_unavailable)}
                                    >
                                        <option value="">Select a completed audience…</option>
                                        {segmentsList.map((seg) => (
                                            <option
                                                key={seg.segment_id}
                                                value={seg.segment_id}
                                                disabled={!segmentOptionIsSelectable(seg)}
                                            >
                                                {segmentOptionLabel(seg)}
                                            </option>
                                        ))}
                                    </select>
                                </Field>
                            ) : null}
                            {needsSegment && props.segments_unavailable ? (
                                <p role="alert" className="border border-border bg-warning-tint px-3 py-2 text-sm text-on-warning-tint">
                                    Audiences could not be read. Retry this page before choosing a sync audience.
                                </p>
                            ) : needsSegment && segmentsList.length === 0 ? (
                                <p className="text-xs text-muted-foreground">
                                    No audiences are available yet. Create an audience with a ready membership before
                                    connecting a sync.
                                </p>
                            ) : null}
                            {needsSegment ? (
                                <Link href="/segments/new" className="text-sm text-muted-foreground underline underline-offset-4 hover:text-foreground">
                                    Create new segment
                                </Link>
                            ) : null}
                            {needsSegment && selectedSegment && !segmentOptionIsSelectable(selectedSegment) ? (
                                <p role="alert" className="border border-border bg-warning-tint px-3 py-2 text-sm text-on-warning-tint">
                                    The selected audience is still building or failed. Choose a completed audience that
                                    is ready before saving or activating this flow.
                                </p>
                            ) : null}

                            {manifest.id === 'meta' && kind === 'audience_sync' ? (
                                <>
                                    {renderTextField('ad_account_id', 'Ad account ID', configPlaceholder('ad_account_id') ?? 'act_123456789')}
                                    {renderTextField('audience_id', 'Custom Audience ID', 'Leave blank to create a new audience')}
                                    {renderTextField('audience_name', 'New audience name', 'OE: High-value cart abandoners')}
                                </>
                            ) : null}

                            {manifest.id === 'meta' && kind === 'event_forward' ? (
                                <>
                                    {renderTextField('pixel_id', 'Pixel ID', configPlaceholder('pixel_id') ?? '123456789012345')}
                                    <Field label="Action source" htmlFor="target-action_source">
                                        <select
                                            id="target-action_source"
                                            className={SELECT_CLASS}
                                            value={strVal(target, 'action_source') || 'website'}
                                            onChange={(e) => setT('action_source', e.target.value)}
                                        >
                                            <option value="website">website</option>
                                            <option value="app">app</option>
                                            <option value="system_generated">system_generated</option>
                                        </select>
                                    </Field>
                                    {renderTextField('graph_api_version', 'Graph API version', 'v25.0')}
                                    {renderTextField('test_event_code', 'Test event code', undefined, 'Optional — required only if you want to send test events to Meta Test Events')}
                                </>
                            ) : null}

                            {manifest.id === 'google_ads' && kind === 'audience_sync' ? (
                                <>
                                    {renderTextField('customer_id', 'Customer ID', configPlaceholder('customer_id') ?? '1234567890', 'Needed when the connection has no customer_id.')}
                                    {renderTextField('user_list_resource_name', 'Customer Match list resource name', 'customers/123.../userLists/456 (leave blank to create)')}
                                    {renderTextField('user_list_name', 'New list name', 'Open-Engage segment')}
                                    {renderTextField('membership_life_span', 'Membership life span (days)', '30', undefined, 'number')}
                                    <Field
                                        label="Google ad user data consent"
                                        htmlFor="target-ad_user_data_consent"
                                        hint="Operator choice for Google Customer Match. Starts unset and is sent as UNSPECIFIED; per-profile consent is checked separately before dispatch."
                                    >
                                        <select
                                            id="target-ad_user_data_consent"
                                            className={SELECT_CLASS}
                                            value={strVal(target, 'ad_user_data_consent')}
                                            onChange={(e) => {
                                                const value = e.target.value;
                                                if (value) setT('ad_user_data_consent', value);
                                                else unsetT('ad_user_data_consent');
                                            }}
                                        >
                                            <option value="">Not specified (unset)</option>
                                            <option value="GRANTED">GRANTED</option>
                                            <option value="DENIED">DENIED</option>
                                            <option value="UNSPECIFIED">UNSPECIFIED</option>
                                        </select>
                                    </Field>
                                    <Field
                                        label="Google ad personalization consent"
                                        htmlFor="target-ad_personalization_consent"
                                        hint="Separate operator choice. Starts unset and is sent as UNSPECIFIED; never inferred as GRANTED."
                                    >
                                        <select
                                            id="target-ad_personalization_consent"
                                            className={SELECT_CLASS}
                                            value={strVal(target, 'ad_personalization_consent')}
                                            onChange={(e) => {
                                                const value = e.target.value;
                                                if (value) setT('ad_personalization_consent', value);
                                                else unsetT('ad_personalization_consent');
                                            }}
                                        >
                                            <option value="">Not specified (unset)</option>
                                            <option value="GRANTED">GRANTED</option>
                                            <option value="DENIED">DENIED</option>
                                            <option value="UNSPECIFIED">UNSPECIFIED</option>
                                        </select>
                                    </Field>
                                    <p className="border border-border bg-muted/40 px-3 py-2 text-xs text-muted-foreground">
                                        A Google Ads developer token (server environment or connection credential) and an MCC login-customer-id are required for live uploads.
                                    </p>
                                </>
                            ) : null}

                            {manifest.id === 'tiktok' && kind === 'audience_sync' ? (
                                <>
                                    {renderTextField('advertiser_id', 'Advertiser ID', configPlaceholder('advertiser_id') ?? '1234567890123456789')}
                                    {renderTextField('audience_id', 'Custom Audience ID', 'Leave blank to create a new audience')}
                                    {renderTextField('audience_name', 'New audience name', 'OE: High-value shoppers')}
                                    <Field label="Identifier type for audience file" htmlFor="target-calculate_type">
                                        <select
                                            id="target-calculate_type"
                                            className={SELECT_CLASS}
                                            value={strVal(target, 'calculate_type') || 'EMAIL_SHA256'}
                                            onChange={(e) => setT('calculate_type', e.target.value)}
                                        >
                                            <option value="EMAIL_SHA256">EMAIL_SHA256</option>
                                            <option value="PHONE_SHA256">PHONE_SHA256</option>
                                        </select>
                                    </Field>
                                    <p className="border border-border bg-warning-tint px-3 py-2 text-sm text-on-warning-tint" role="status">
                                        TikTok requires at least 1,000 matched users after audience updates. File uploads are SHA-256 hashed per identifier type.
                                    </p>
                                </>
                            ) : null}

                            {manifest.id === 'tiktok' && kind === 'event_forward' ? (
                                <>{renderTextField('pixel_code', 'Pixel code', configPlaceholder('pixel_code'))}</>
                            ) : null}

                            {manifest.id === 'google_analytics' && kind === 'event_forward' ? (
                                <>{renderTextField('measurement_id', 'Measurement ID', configPlaceholder('measurement_id') ?? 'G-XXXXXXXXXX')}</>
                            ) : null}

                            {manifest.id === 'hubspot' && kind === 'record_sync' ? (
                                <>
                                    {renderTextField('id_property', 'ID property', 'email')}
                                    <div>
                                        <div className="mb-1 text-sm font-medium">Field mappings</div>
                                        {renderMappingRows(
                                            hubspotFieldRows,
                                            (rows) => updateStringRows(setHubspotFieldRows, rows, 'field_mappings'),
                                            'From profile field (e.g. first_name, email, phone)',
                                            'To HubSpot property (e.g. firstname)',
                                            'Add mapping',
                                        )}
                                    </div>
                                    <div>
                                        <div className="mb-1 text-sm font-medium">Default properties (optional)</div>
                                        {renderMappingRows(
                                            hubspotDefaultRows,
                                            (rows) => updateStringRows(setHubspotDefaultRows, rows, 'default_properties'),
                                            'HubSpot property',
                                            'Static value',
                                            'Add default',
                                        )}
                                    </div>
                                </>
                            ) : null}

                            {manifest.id === 'mailchimp' && kind === 'audience_sync' ? (
                                <>
                                    {renderTextField('list_id', 'Mailchimp Audience / List ID', 'a1b2c3d4e5')}
                                    <Field label="Status for new members" htmlFor="target-status_on_add">
                                        <select
                                            id="target-status_on_add"
                                            className={SELECT_CLASS}
                                            value={strVal(target, 'status_on_add') || 'subscribed'}
                                            onChange={(e) => setT('status_on_add', e.target.value)}
                                        >
                                            <option value="subscribed">subscribed</option>
                                            <option value="pending">pending</option>
                                        </select>
                                    </Field>
                                    <label className="flex items-center gap-2 text-sm">
                                        <Checkbox
                                            checked={target.unsubscribe_on_remove !== false}
                                            onCheckedChange={(checked: boolean) => setT('unsubscribe_on_remove', checked)}
                                        />
                                        Unsubscribe on segment exit
                                    </label>
                                    <div>
                                        <div className="mb-1 text-sm font-medium">Merge fields</div>
                                        {renderMappingRows(
                                            mailchimpMergeRows,
                                            (rows) => updateStringRows(setMailchimpMergeRows, rows, 'merge_fields'),
                                            'From profile attribute (e.g. first_name)',
                                            'To Mailchimp tag (e.g. FNAME)',
                                            'Add merge field',
                                        )}
                                    </div>
                                </>
                            ) : null}

                            {manifest.id === 'slack' && kind === 'notification' ? (
                                <>
                                    {renderTextField('channel', 'Channel', 'C0123456789', 'Channel ID like C0123456789 (invite the Slack bot to the channel first)')}
                                    <Field
                                        label="Message template"
                                        htmlFor="target-text_template"
                                        hint="Available variables: {{user_id}}, {{event_type}}, {{segment_id}}, {{journey_id}}"
                                    >
                                        <Textarea
                                            id="target-text_template"
                                            rows={3}
                                            value={strVal(target, 'text_template')}
                                            onChange={(e) => setT('text_template', e.target.value)}
                                        />
                                    </Field>
                                    <Field label="Segment trigger (optional)" htmlFor="slack-segment-trigger">
                                        <select
                                            id="slack-segment-trigger"
                                            className={SELECT_CLASS}
                                            value={segmentId}
                                            onChange={(e) => { setSegmentId(e.target.value); markDirty(); }}
                                            disabled={Boolean(props.segments_unavailable)}
                                        >
                                            <option value="">Trigger on selected events (no single segment)</option>
                                            {segmentsList.map((seg) => (
                                                <option
                                                    key={seg.segment_id}
                                                    value={seg.segment_id}
                                                    disabled={!segmentOptionIsSelectable(seg)}
                                                >
                                                    {segmentOptionLabel(seg)}
                                                </option>
                                            ))}
                                        </select>
                                    </Field>
                                    {!segmentId ? (
                                        <div>
                                            <div className="mb-1 text-sm font-medium">Lifecycle events</div>
                                            <div className="grid grid-cols-1 gap-2 sm:grid-cols-2">
                                                {LIFECYCLE_EVENTS.map((eventType) => (
                                                    <label key={eventType} className="flex items-center gap-2 text-sm">
                                                        <Checkbox
                                                            checked={slackEventTypes.includes(eventType)}
                                                            onCheckedChange={() => onSlackEventToggle(eventType)}
                                                        />
                                                        <code className="font-mono text-xs">{eventType}</code>
                                                    </label>
                                                ))}
                                            </div>
                                        </div>
                                    ) : null}
                                </>
                            ) : null}

                            {stepError ? (
                                <div className="border border-border bg-warning-tint px-3 py-2 text-sm text-on-warning-tint" role="alert">
                                    {stepError}
                                </div>
                            ) : null}
                            <ProblemAlert error={fieldError} />
                        </CardContent>
                    </Card>
                    <div className="flex flex-col-reverse gap-2 sm:flex-row sm:justify-between">
                        <Button type="button" variant="outline" onClick={() => setStep(1)}>
                            <ArrowLeftIcon aria-hidden="true" /> Back
                        </Button>
                        <Button type="button" disabled={!canManage || busy === 'save'} onClick={() => void submitStep2()}>
                            {busy === 'save' ? 'Saving…' : 'Save & continue'} <ArrowRightIcon aria-hidden="true" />
                        </Button>
                    </div>
                </div>
            ) : step === 3 ? (
                <div className="grid grid-cols-1 gap-4 lg:grid-cols-3">
                    <div className="space-y-4 lg:col-span-2">
                        <Card>
                            <CardContent className="space-y-1 py-4 text-sm">
                                <p>
                                    <strong>{conn?.name ?? 'No connection yet'}</strong>
                                    {conn ? <span className="text-muted-foreground"> · {accountSummary(conn)}</span> : null}
                                </p>
                                <p className="text-xs text-muted-foreground">Token encrypted at rest — never logged</p>
                            </CardContent>
                        </Card>

                        <Card>
                            <CardHeader>
                                <CardTitle>Mapping</CardTitle>
                                <CardDescription>How profiles and events are matched at the destination.</CardDescription>
                            </CardHeader>
                            <CardContent className="space-y-5">
                                {kind === 'audience_sync' || kind === 'event_forward' ? (
                                    <div>
                                        <div className="mb-2 text-sm font-medium">Identifier priority</div>
                                        <div className="space-y-1.5">
                                            {identifierPriority.map((key, index) => {
                                                const meta = IDENTIFIERS.find((entry) => entry.key === key);
                                                return (
                                                    <div key={key} className="flex flex-wrap items-center gap-2 border border-border px-3 py-1.5 text-sm">
                                                        <span className="min-w-40 flex-1">
                                                            {index + 1}. {meta?.label ?? key}
                                                        </span>
                                                        <Button
                                                            type="button"
                                                            size="xs"
                                                            variant="outline"
                                                            disabled={index === 0}
                                                            onClick={() => {
                                                                const next = [...identifierPriority];
                                                                [next[index - 1], next[index]] = [next[index], next[index - 1]];
                                                                updateIdentifierPriority(next);
                                                            }}
                                                        >
                                                            Up
                                                        </Button>
                                                        <Button
                                                            type="button"
                                                            size="xs"
                                                            variant="outline"
                                                            disabled={index === identifierPriority.length - 1}
                                                            onClick={() => {
                                                                const next = [...identifierPriority];
                                                                [next[index + 1], next[index]] = [next[index], next[index + 1]];
                                                                updateIdentifierPriority(next);
                                                            }}
                                                        >
                                                            Down
                                                        </Button>
                                                        <Button
                                                            type="button"
                                                            size="xs"
                                                            variant="outline"
                                                            disabled={identifierPriority.length <= 1}
                                                            onClick={() => updateIdentifierPriority(identifierPriority.filter((_, i) => i !== index))}
                                                        >
                                                            Remove
                                                        </Button>
                                                    </div>
                                                );
                                            })}
                                        </div>
                                        <div className="mt-2 flex flex-wrap gap-1.5">
                                            {IDENTIFIERS.filter((entry) => !identifierPriority.includes(entry.key)).map((entry) => (
                                                <Button
                                                    key={entry.key}
                                                    type="button"
                                                    size="xs"
                                                    variant="outline"
                                                    onClick={() => updateIdentifierPriority([...identifierPriority, entry.key])}
                                                >
                                                    Add {entry.label}
                                                </Button>
                                            ))}
                                        </div>
                                        {identifierPriority.length === 0 ? (
                                            <p className="mt-1 text-xs text-muted-foreground">Keep at least one identifier enabled.</p>
                                        ) : null}
                                    </div>
                                ) : null}

                                {kind === 'audience_sync' ? (
                                    <div className="space-y-2">
                                        <label className="flex items-center gap-2 text-sm">
                                            <Checkbox
                                                checked={target.remove_on_exit !== false}
                                                onCheckedChange={(checked: boolean) => setT('remove_on_exit', checked)}
                                            />
                                            Remove users on segment exit
                                        </label>
                                        <label className="flex items-center gap-2 text-sm">
                                            <Checkbox
                                                checked={target.remove_on_erasure !== false}
                                                onCheckedChange={(checked: boolean) => setT('remove_on_erasure', checked)}
                                            />
                                            Remove users on GDPR erasure
                                        </label>
                                        {manifest.id === 'tiktok' ? (
                                            <p className="text-xs text-muted-foreground">
                                                TikTok file sync uses the single identifier type chosen in Step 2 ({strVal(target, 'calculate_type') || 'EMAIL_SHA256'}).
                                            </p>
                                        ) : null}
                                    </div>
                                ) : null}

                                {kind === 'event_forward' ? (
                                    <>
                                        <div>
                                            <div className="mb-1 text-sm font-medium">Event mapping</div>
                                            {renderMappingRows(
                                                eventRows,
                                                updateEventRows,
                                                'From (Open-Engage event name)',
                                                `To (${manifest.name} event name)`,
                                                'Add mapping',
                                            )}
                                        </div>
                                        <div>
                                            <div className="mb-1 text-sm font-medium">Custom parameter mapping</div>
                                            {renderMappingRows(
                                                paramRows,
                                                (rows) => updateStringRows(setParamRows, rows, 'param_mapping'),
                                                'From property key',
                                                'To custom_data/params key',
                                                'Add parameter mapping',
                                            )}
                                        </div>
                                    </>
                                ) : null}

                                {kind === 'record_sync' || kind === 'notification' ? (
                                    <div className="space-y-2 text-sm">
                                        {kind === 'record_sync' ? (
                                            <>
                                                <p>
                                                    <span className="text-muted-foreground">ID property: </span>
                                                    {strVal(target, 'id_property') || 'email'}
                                                </p>
                                                {hubspotFieldRows.filter((r) => r.from.trim()).length > 0 ? (
                                                    <ul className="list-disc pl-5 text-muted-foreground">
                                                        {hubspotFieldRows
                                                            .filter((r) => r.from.trim())
                                                            .map((r, i) => (
                                                                <li key={i}>
                                                                    {r.from} → {r.to}
                                                                </li>
                                                            ))}
                                                    </ul>
                                                ) : (
                                                    <p className="text-muted-foreground">No field mappings yet.</p>
                                                )}
                                            </>
                                        ) : (
                                            <>
                                                <p>
                                                    <span className="text-muted-foreground">Channel: </span>
                                                    {strVal(target, 'channel') || '—'}
                                                </p>
                                                <p className="whitespace-pre-wrap border border-border bg-muted/40 px-3 py-2 font-mono text-xs">
                                                    {strVal(target, 'text_template')}
                                                </p>
                                            </>
                                        )}
                                        <Button type="button" variant="outline" size="sm" onClick={() => setStep(2)}>
                                            Back to edit target
                                        </Button>
                                    </div>
                                ) : null}
                            </CardContent>
                        </Card>

                        <Card>
                            <CardHeader>
                                <CardTitle>Sample payload</CardTitle>
                                <CardDescription>Illustrative preview — identifiers are hashed from the encrypted vault at send time; tokens and query secrets never appear in previews.</CardDescription>
                            </CardHeader>
                            <CardContent>
                                <pre className="overflow-x-auto border border-border bg-muted/40 p-4 font-mono text-xs">
                                    {JSON.stringify(samplePreview(), null, 2)}
                                </pre>
                            </CardContent>
                        </Card>

                        {stepError ? (
                            <div className="border border-border bg-warning-tint px-3 py-2 text-sm text-on-warning-tint" role="alert">
                                {stepError}
                            </div>
                        ) : null}
                        <ProblemAlert error={fieldError} />
                    </div>

                    <div className="space-y-4 lg:col-span-1">
                        <Card>
                            <CardHeader>
                                <CardTitle>Connection test</CardTitle>
                                <CardDescription>Checks credentials and target access without adding users or sending live conversions.</CardDescription>
                            </CardHeader>
                            <CardContent className="space-y-3 text-sm">
                                {flow?.tested_ok ? (
                                    dirtyTarget ? (
                                        <p className="border border-border bg-warning-tint px-3 py-2 text-on-warning-tint">
                                            Tested — but you have unsaved mapping changes. Test again to update the saved test.
                                        </p>
                                    ) : (
                                        <p className="border border-border bg-success-tint px-3 py-2 text-on-success-tint">Tested ✓</p>
                                    )
                                ) : (
                                    <p className="border border-border bg-muted/40 px-3 py-2 text-muted-foreground">Not tested yet</p>
                                )}
                                {testResult ? (
                                    <div
                                        className={
                                            testResult.ok
                                                ? 'border border-border bg-success-tint px-3 py-2 text-on-success-tint'
                                                : 'border border-border bg-warning-tint px-3 py-2 text-on-warning-tint'
                                        }
                                        role="status"
                                    >
                                        <div className="font-medium">{testResult.ok ? 'Test passed' : 'Test failed'}</div>
                                        <p className="mt-0.5 break-words">{testResult.detail}</p>
                                        {testResult.latency_ms != null ? <p className="text-xs">{testResult.latency_ms} ms</p> : null}
                                    </div>
                                ) : null}
                                <Button
                                    type="button"
                                    className="w-full sm:w-auto"
                                    disabled={!canManage || busy === 'test'}
                                    onClick={() => {
                                        setBusy('test');
                                        void runTest(false).finally(() => setBusy(null));
                                    }}
                                >
                                    {busy === 'test' ? 'Testing…' : 'Run test'}
                                </Button>
                                <p className="text-xs text-muted-foreground">
                                    Test checks credentials and target access without adding users or sending live conversions.
                                </p>
                                {manifest.id === 'meta' && kind === 'event_forward' && strVal(target, 'test_event_code') ? (
                                    <div className="space-y-1">
                                        <Button
                                            type="button"
                                            variant="outline"
                                            className="w-full sm:w-auto"
                                            disabled={!canManage || busy === 'test-event'}
                                            onClick={() => {
                                                setBusy('test-event');
                                                void runTest(true).finally(() => setBusy(null));
                                            }}
                                        >
                                            {busy === 'test-event' ? 'Sending…' : 'Send test event to Meta Test Events'}
                                        </Button>
                                        <p className="text-xs text-muted-foreground">
                                            Sends one test event with your test_event_code (visible in Meta Test Events only).
                                        </p>
                                    </div>
                                ) : null}
                                {manifest.id === 'slack' ? (
                                    <div className="space-y-1">
                                        <Button
                                            type="button"
                                            variant="outline"
                                            className="w-full sm:w-auto"
                                            disabled={!canManage || busy === 'test-event'}
                                            onClick={() => {
                                                setBusy('test-event');
                                                void runTest(true).finally(() => setBusy(null));
                                            }}
                                        >
                                            {busy === 'test-event' ? 'Sending…' : 'Send test message to Slack'}
                                        </Button>
                                        <p className="text-xs text-muted-foreground">Posts one real message to the selected channel.</p>
                                    </div>
                                ) : null}
                            </CardContent>
                        </Card>

                        <Card>
                            <CardHeader>
                                <CardTitle>Review preview</CardTitle>
                            </CardHeader>
                            <CardContent className="space-y-3 text-sm">
                                <dl className="space-y-1.5">
                                    <div>
                                        <dt className="text-muted-foreground">Flow</dt>
                                        <dd className="font-medium">{flow?.name ?? resolvedFlowName()}</dd>
                                    </div>
                                    {segmentId && selectedSegment ? (
                                        <div>
                                            <dt className="text-muted-foreground">Segment</dt>
                                            <dd>
                                                {selectedSegment.name} ({selectedSegment.member_count != null ? selectedSegment.member_count.toLocaleString() : '—'} profiles)
                                            </dd>
                                        </div>
                                    ) : null}
                                    {kind === 'audience_sync' || kind === 'event_forward' ? (
                                        <div>
                                            <dt className="text-muted-foreground">Identifiers</dt>
                                            <dd>{identifierPriority.join(' → ')}</dd>
                                        </div>
                                    ) : null}
                                    <p className="text-xs text-muted-foreground">The first sync backfills current segment members.</p>
                                </dl>
                                <Button
                                    type="button"
                                    className="w-full sm:w-auto"
                                    disabled={!flow}
                                    onClick={() => {
                                        setMaxReachedStep((prev) => Math.max(prev, 4));
                                        setStep(4);
                                    }}
                                >
                                    Continue to review <ArrowRightIcon aria-hidden="true" />
                                </Button>
                            </CardContent>
                        </Card>
                    </div>
                </div>
            ) : (
                <div className="space-y-4">
                    <Card>
                        <CardHeader>
                            <CardTitle>Review &amp; activate</CardTitle>
                            <CardDescription>Confirm the setup, then activate the flow.</CardDescription>
                        </CardHeader>
                        <CardContent className="space-y-4">
                            <DefinitionList
                                items={[
                                    ['Provider & connection', conn ? `${manifest.name} · ${conn.name}` : manifest.name],
                                    ['Flow', flow?.name ?? resolvedFlowName()],
                                    ['Type', flowKindLabel(kind)],
                                    [
                                        'Segment',
                                        segmentId
                                            ? selectedSegment
                                                ? `${selectedSegment.name} (${selectedSegment.member_count != null ? selectedSegment.member_count.toLocaleString() : '—'} profiles)`
                                                : segmentId
                                            : '—',
                                    ],
                                    ['Target', targetSummary(flow ?? { kind, target })],
                                    ...(kind === 'audience_sync'
                                        ? ([
                                              ['Remove on exit', target.remove_on_exit !== false ? 'Yes' : 'No'],
                                              ['Erasure removal', target.remove_on_erasure !== false ? 'Yes' : 'No'],
                                          ] as Array<[string, string]>)
                                        : []),
                                    [
                                        'Test status',
                                        flow?.tested_ok && !dirtyTarget ? 'Tested with current settings' : 'Not tested with current settings',
                                    ],
                                ]}
                            />
                            {testResult ? (
                                <div
                                    className={
                                        testResult.ok
                                            ? 'border border-border bg-success-tint px-3 py-2 text-sm text-on-success-tint'
                                            : 'border border-border bg-warning-tint px-3 py-2 text-sm text-on-warning-tint'
                                    }
                                    role="status"
                                >
                                    {testResult.detail}
                                    {testResult.latency_ms != null ? ` (${testResult.latency_ms} ms)` : ''}
                                </div>
                            ) : null}
                            {needsSegment ? (
                                <label className="flex items-center gap-2 text-sm">
                                    <Checkbox
                                        checked={backfillNow}
                                        onCheckedChange={(checked: boolean) => setBackfillNow(checked)}
                                    />
                                    Queue an initial sync of current segment members after activation
                                </label>
                            ) : null}
                            {stepError ? (
                                <div className="border border-border bg-warning-tint px-3 py-2 text-sm text-on-warning-tint" role="alert">
                                    {stepError}
                                    {activateNeedsTest ? (
                                        <span className="mt-2 block">
                                            <Button type="button" size="sm" variant="outline" onClick={() => setStep(3)}>
                                                Back to Map &amp; test
                                            </Button>
                                        </span>
                                    ) : null}
                                </div>
                            ) : null}
                            <ProblemAlert error={fieldError} />
                            <div className="flex flex-col-reverse gap-2 sm:flex-row sm:justify-between">
                                <div className="flex flex-wrap gap-2">
                                    <Button type="button" variant="outline" onClick={() => setStep(3)}>
                                        <ArrowLeftIcon aria-hidden="true" /> Back
                                    </Button>
                                    <Button type="button" variant="outline" disabled={!canManage || busy === 'paused'} onClick={() => void handleSavePaused()}>
                                        {busy === 'paused' ? 'Saving…' : 'Save as paused'}
                                    </Button>
                                </div>
                                <Button type="button" disabled={!canManage || busy === 'activate' || !conn} onClick={() => void handleActivate()}>
                                    {busy === 'activate' ? 'Activating…' : 'Activate flow'}
                                </Button>
                            </div>
                        </CardContent>
                    </Card>
                </div>
            )}
        </DashboardLayout>
    );
}
