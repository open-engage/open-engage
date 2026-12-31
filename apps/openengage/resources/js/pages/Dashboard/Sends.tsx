import * as React from 'react';

import { Head, Link, router } from '@inertiajs/react';
import { PaperPlaneTiltIcon, PlusIcon } from '@phosphor-icons/react';
import { toast } from '../../lib/toast';

import DashboardLayout from '../../layouts/DashboardLayout';
import { apiGet, apiPost } from '../../lib/api';
import type { ApiErrorInfo } from '../../lib/api';
import { channelLabel, humanizeToken, isSelectableDefault } from '../../lib/channels';
import { usePermissions } from '../../lib/session';
import type {
    ChannelConnection,
    ChannelConnectionList,
    ChannelProviderCatalog,
    ChannelProviderManifest,
    PageList,
    SendRecord,
    SessionInfo,
    TemplateRecord,
} from '../../lib/types';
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
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '../../components/ui/tabs';
import { Field, JsonEditor, ProblemAlert, fieldMessage, parseJsonText } from '../../components/forms';
import {
    Select,
    SelectContent,
    SelectGroup,
    SelectItem,
    SelectLabel,
    SelectTrigger,
    SelectValue,
} from '../../components/ui/select';
import { Textarea } from '../../components/ui/textarea';
import { EmptyState, JsonView, NextPage, PageHeader, ShortId, StatusBadge, Ts } from '../../components/shared';
import { ProviderLogo } from '../../components/providers/ProviderLogo';
import { SendReason } from '../../components/delivery/SendReasonView';

interface Props {
    sends: PageList<SendRecord>;
    filters?: Record<string, string | null>;
    session?: SessionInfo;
}

const LEDGER_STATUSES = [
    'queued',
    'sending',
    'accepted',
    'delivered',
    'opened',
    'clicked',
    'bounced',
    'failed',
    'suppressed',
    'reconciled',
];

const USER_ID_RE = /^usr_[0-9a-f]{32}$/;

export const DIRECT_SEND_CHANNELS = ['email', 'sms', 'push', 'in_app'] as const;
export type DirectSendChannel = (typeof DIRECT_SEND_CHANNELS)[number];

export const SEND_FILTER_CHANNELS = ['email', 'sms', 'push', 'in_app', 'webhook'] as const;

export const DIRECT_SEND_CHANNEL_OPTIONS: Array<{ value: DirectSendChannel; label: string }> = DIRECT_SEND_CHANNELS.map(
    (value) => ({ value, label: channelLabel(value) }),
);

export const SEND_CHANNEL_FILTER_OPTIONS: Array<{ value: string; label: string }> = SEND_FILTER_CHANNELS.map(
    (value) => ({ value, label: channelLabel(value) }),
);

export function isDirectSendChannel(value: string | null | undefined): value is DirectSendChannel {
    return (DIRECT_SEND_CHANNELS as readonly string[]).includes(value ?? '');
}

export function directSendChannelFrom(value: string | null | undefined): DirectSendChannel {
    return isDirectSendChannel(value) ? value : 'email';
}

export function normalizeSendChannelFilter(value: string | null | undefined): string {
    const raw = (value ?? '').trim();
    return (SEND_FILTER_CHANNELS as readonly string[]).includes(raw) ? raw : '';
}

export function isLegacySendChannelFilter(value: string | null | undefined): boolean {
    return (value ?? '').trim() === 'in_app_webhook';
}

export interface TemplateFormPayloadInput {
    name: string;
    channel: string;
    subject?: string;
    body: string;
    fromEmail?: string;
    fromName?: string;
    replyTo?: string;
    connectionId?: string | null;
}

export interface TemplatePayload {
    name: string;
    channel: DirectSendChannel;
    body: string;
    subject?: string;
    from_email?: string;
    from_name?: string;
    reply_to?: string;
    connection_id?: string;
}

export function buildTemplatePayload(input: TemplateFormPayloadInput): TemplatePayload {
    const channel = directSendChannelFrom(input.channel);
    const payload: TemplatePayload = {
        name: input.name.trim(),
        channel,
        body: input.body,
    };
    if (channel === 'email') {
        payload.subject = (input.subject ?? '').trim();
        if (input.fromEmail?.trim()) payload.from_email = input.fromEmail.trim();
        if (input.fromName?.trim()) payload.from_name = input.fromName.trim();
        if (input.replyTo?.trim()) payload.reply_to = input.replyTo.trim();
    }
    if (input.connectionId?.trim()) {
        payload.connection_id = input.connectionId.trim();
    }
    return payload;
}

export type SendRouteSelection =
    | { kind: 'default' }
    | { kind: 'provider'; providerKey: string }
    | { kind: 'connection'; connectionId: string };

export const DEFAULT_SEND_ROUTE_VALUE = 'default';

export function encodeSendRouteSelection(selection: SendRouteSelection): string {
    if (selection.kind === 'provider') {
        return `provider:${selection.providerKey}`;
    }
    if (selection.kind === 'connection') {
        return `connection:${selection.connectionId}`;
    }
    return DEFAULT_SEND_ROUTE_VALUE;
}

export function parseSendRouteSelection(value: string | null | undefined): SendRouteSelection {
    const raw = (value ?? '').trim();
    if (raw.startsWith('provider:')) {
        const providerKey = raw.slice('provider:'.length).trim();
        if (providerKey) {
            return { kind: 'provider', providerKey };
        }
    }
    if (raw.startsWith('connection:')) {
        const connectionId = raw.slice('connection:'.length).trim();
        if (connectionId) {
            return { kind: 'connection', connectionId };
        }
    }
    return { kind: 'default' };
}

export function templateConnectionIdFromSelection(value: string | null | undefined): string | null {
    const parsed = parseSendRouteSelection(value);
    return parsed.kind === 'connection' ? parsed.connectionId : null;
}

export interface SendRoutePayload {
    connection_id?: string;
    provider_key?: string;
}

export function sendRoutePayload(selection: SendRouteSelection | string | null | undefined): SendRoutePayload {
    const parsed = typeof selection === 'string' || selection == null ? parseSendRouteSelection(selection) : selection;
    if (parsed.kind === 'connection') {
        return { connection_id: parsed.connectionId };
    }
    if (parsed.kind === 'provider') {
        return { provider_key: parsed.providerKey };
    }
    return {};
}

export interface SendMessagePayloadInput {
    userId: string;
    templateId: string;
    channel: string;
    data: Record<string, unknown>;
    route?: SendRouteSelection | string | null;
}

export interface SendMessagePayload {
    user_id: string;
    template_id: string;
    channel: DirectSendChannel;
    data: Record<string, unknown>;
    connection_id?: string;
    provider_key?: string;
}

export function buildSendMessagePayload(input: SendMessagePayloadInput): SendMessagePayload {
    return {
        user_id: input.userId.trim(),
        template_id: input.templateId,
        channel: directSendChannelFrom(input.channel),
        data: input.data,
        ...sendRoutePayload(input.route),
    };
}

export function sendRouteGuidance(selection: SendRouteSelection, label?: string): string {
    if (selection.kind === 'connection') {
        return `Pins this send to ${label ?? 'the selected connection'} with no fallback.`;
    }
    if (selection.kind === 'provider') {
        return `Restricts routing and fallback to ${label ?? 'the selected provider'}.`;
    }
    return 'Uses the channel default route and its fallback order.';
}

export interface SendChannelDirectory {
    manifests: ChannelProviderManifest[];
    connections: ChannelConnection[];
}

export function eligibleSendConnections(connections: ChannelConnection[]): ChannelConnection[] {
    return connections.filter(isSelectableDefault);
}

export function sendProviderOverrideOptions(directory: SendChannelDirectory | undefined): Array<{
    value: string;
    label: string;
}> {
    if (!directory) {
        return [];
    }
    const seen = new Set<string>();
    const options: Array<{ value: string; label: string }> = [];
    for (const manifest of directory.manifests) {
        if (manifest.deprecated || manifest.status === 'disabled' || manifest.capabilities?.direct_send === false) {
            continue;
        }
        if (seen.has(manifest.provider_key)) {
            continue;
        }
        seen.add(manifest.provider_key);
        options.push({
            value: `provider:${manifest.provider_key}`,
            label: manifest.name || humanizeToken(manifest.provider_key),
        });
    }
    for (const connection of eligibleSendConnections(directory.connections)) {
        if (seen.has(connection.provider_key)) {
            continue;
        }
        seen.add(connection.provider_key);
        const manifest = directory.manifests.find((entry) => entry.provider_key === connection.provider_key);
        options.push({
            value: `provider:${connection.provider_key}`,
            label: manifest?.name || humanizeToken(connection.provider_key),
        });
    }
    return options;
}

export function sendConnectionOverrideOptions(directory: SendChannelDirectory | undefined): Array<{
    value: string;
    label: string;
}> {
    if (!directory) {
        return [];
    }
    return eligibleSendConnections(directory.connections).map((connection) => {
        const manifest = directory.manifests.find((entry) => entry.provider_key === connection.provider_key);
        const providerName = manifest?.name || humanizeToken(connection.provider_key);
        return {
            value: `connection:${connection.connection_id}`,
            label: `${connection.name} · ${providerName}`,
        };
    });
}

export interface SendProviderDisplay {
    providerKey: string | null;
    providerName: string;
    logo: { key?: string | null; src?: string | null; alt?: string | null } | null;
    connectionId: string | null;
    connectionName: string | null;
    isDefaultRoute: boolean;
}

function isRouteSentinel(value: string, channel: string): boolean {
    const key = value.toLowerCase();
    if (key === '' || key === 'route') {
        return true;
    }
    if (channel === 'push' && (key === 'push' || key === 'in_app' || key === 'in_app_webhook')) {
        return true;
    }
    if (channel === 'in_app' && (key === 'in_app' || key === 'in_app_webhook')) {
        return true;
    }
    return channel === 'webhook' && key === 'webhook';
}

export function resolveSendProviderDisplay(
    record: Pick<SendRecord, 'channel' | 'provider'> & {
        connection_id?: string | null;
        connection_name?: string | null;
    },
    manifests: ChannelProviderManifest[] = [],
    connections: ChannelConnection[] = [],
): SendProviderDisplay {
    const channel = record.channel ?? '';
    const connection = connections.find((entry) => entry.connection_id === record.connection_id) ?? null;
    const rawProvider = (record.provider ?? '').trim();
    const isDefaultRoute = rawProvider === '' || isRouteSentinel(rawProvider, channel);
    let providerKey: string | null = isDefaultRoute ? null : rawProvider;
    if (!providerKey && connection) {
        providerKey = connection.provider_key;
    }
    if (!providerKey && channel === 'in_app') {
        providerKey = manifests.find((manifest) => manifest.source === 'builtin')?.provider_key ?? null;
    }
    const manifest = providerKey ? (manifests.find((entry) => entry.provider_key === providerKey) ?? null) : null;
    return {
        providerKey,
        providerName: manifest?.name || (providerKey ? humanizeToken(providerKey) : 'Channel default'),
        logo: manifest?.logo ?? null,
        connectionId: record.connection_id ?? connection?.connection_id ?? null,
        connectionName: record.connection_name ?? connection?.name ?? null,
        isDefaultRoute,
    };
}

export function SendProviderCell({ display }: { display: SendProviderDisplay }) {
    const connectionLabel = display.connectionName ?? (display.connectionId ? truncHash(display.connectionId) : null);
    return (
        <div className="flex min-w-0 items-center gap-2">
            {display.providerKey ? (
                <ProviderLogo
                    providerKey={display.providerKey}
                    name={display.providerName}
                    logo={display.logo}
                    size="sm"
                />
            ) : null}
            <div className="min-w-0">
                <p className="truncate text-[13px] font-medium text-foreground">{display.providerName}</p>
                {connectionLabel ? (
                    <p className="truncate text-[10px] text-muted-foreground" title={connectionLabel}>
                        {connectionLabel}
                    </p>
                ) : null}
            </div>
        </div>
    );
}

interface PreviewResult {
    subject?: string | null;
    body?: string;
    missing_variables?: string[];
    [key: string]: unknown;
}

function truncHash(value?: string | null): string {
    if (!value) {
        return '—';
    }
    return value.length > 16 ? `${value.slice(0, 8)}…${value.slice(-4)}` : value;
}

function TemplateFormDialog({
    open,
    onOpenChange,
    csrf,
    directories,
    directoryLoading,
    directoryError,
    onCreated,
}: {
    open: boolean;
    onOpenChange: (open: boolean) => void;
    csrf: string | null;
    directories: Partial<Record<DirectSendChannel, SendChannelDirectory>>;
    directoryLoading: boolean;
    directoryError: ApiErrorInfo | null;
    onCreated: () => void;
}) {
    const [name, setName] = React.useState('');
    const [channel, setChannel] = React.useState<DirectSendChannel>('email');
    const [subject, setSubject] = React.useState('');
    const [body, setBody] = React.useState('');
    const [fromEmail, setFromEmail] = React.useState('');
    const [fromName, setFromName] = React.useState('');
    const [replyTo, setReplyTo] = React.useState('');
    const [connectionSelection, setConnectionSelection] = React.useState(DEFAULT_SEND_ROUTE_VALUE);
    const [error, setError] = React.useState<ApiErrorInfo | null>(null);
    const [busy, setBusy] = React.useState(false);

    React.useEffect(() => {
        if (open) {
            setName('');
            setChannel('email');
            setSubject('');
            setBody('');
            setFromEmail('');
            setFromName('');
            setReplyTo('');
            setConnectionSelection(DEFAULT_SEND_ROUTE_VALUE);
            setError(null);
        }
    }, [open]);

    const connectionOptions = sendConnectionOverrideOptions(directories[channel]);

    const submit = async (event: React.FormEvent) => {
        event.preventDefault();
        setError(null);
        const payload = buildTemplatePayload({
            name,
            channel,
            subject,
            body,
            fromEmail,
            fromName,
            replyTo,
            connectionId: templateConnectionIdFromSelection(connectionSelection),
        });
        setBusy(true);
        const result = await apiPost<TemplateRecord>('/v1/templates', payload, { csrf, quiet: true });
        setBusy(false);
        if (result.ok) {
            toast.success('Template created.');
            onOpenChange(false);
            onCreated();
        } else {
            setError(result.error);
        }
    };

    return (
        <Dialog open={open} onOpenChange={onOpenChange}>
            <DialogContent className="sm:max-w-2xl">
                <DialogHeader>
                    <DialogTitle>New template</DialogTitle>
                    <DialogDescription>
                        Templates render Liquid-style variables from the root context:{' '}
                        <code className="font-mono">{'{{ data.first_name }}'}</code>,{' '}
                        <code className="font-mono">{'{{ profile.user_id }}'}</code>,{' '}
                        <code className="font-mono">{'{{ event.type }}'}</code>. Email templates require a subject.
                        Templates target direct-send channels; webhook delivery is configured under{' '}
                        <Link href="/destinations" className="underline underline-offset-4 hover:text-foreground">
                            Destinations
                        </Link>
                        .
                    </DialogDescription>
                </DialogHeader>
                <form onSubmit={submit} className="space-y-4">
                    <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
                        <Field label="Name" htmlFor="tpl-name" error={fieldMessage(error, 'name')}>
                            <Input
                                id="tpl-name"
                                value={name}
                                onChange={(event) => setName(event.target.value)}
                                maxLength={200}
                                required
                            />
                        </Field>
                        <Field
                            label="Channel"
                            htmlFor="tpl-channel"
                            error={fieldMessage(error, 'channel')}
                            hint="Webhook is not a direct-send template channel."
                        >
                            <Select
                                id="tpl-channel"
                                value={channel}
                                onValueChange={(value) => {
                                    setChannel(directSendChannelFrom(value));
                                    setConnectionSelection(DEFAULT_SEND_ROUTE_VALUE);
                                }}
                                items={Object.fromEntries(
                                    DIRECT_SEND_CHANNEL_OPTIONS.map((option) => [option.value, option.label]),
                                )}
                            >
                                <SelectTrigger className="w-full">
                                    <SelectValue />
                                </SelectTrigger>
                                <SelectContent>
                                    {DIRECT_SEND_CHANNEL_OPTIONS.map((option) => (
                                        <SelectItem key={option.value} value={option.value}>
                                            {option.label}
                                        </SelectItem>
                                    ))}
                                </SelectContent>
                            </Select>
                        </Field>
                    </div>
                    <Field
                        label="Connection override (optional)"
                        htmlFor="tpl-connection"
                        error={fieldMessage(error, 'connection_id')}
                        hint={
                            directoryLoading
                                ? 'Loading channel connections…'
                                : directoryError
                                  ? 'Connections could not be loaded; the channel default route will be used.'
                                  : connectionSelection !== DEFAULT_SEND_ROUTE_VALUE
                                    ? sendRouteGuidance(
                                          parseSendRouteSelection(connectionSelection),
                                          connectionOptions.find((option) => option.value === connectionSelection)
                                              ?.label,
                                      )
                                    : 'Uses the channel default route. Selecting a connection pins templates created with this connection with no fallback.'
                        }
                    >
                        <Select
                            id="tpl-connection"
                            value={connectionSelection}
                            onValueChange={(value) => setConnectionSelection(value ?? DEFAULT_SEND_ROUTE_VALUE)}
                            items={{
                                [DEFAULT_SEND_ROUTE_VALUE]: 'Use channel default',
                                ...Object.fromEntries(connectionOptions.map((option) => [option.value, option.label])),
                            }}
                        >
                            <SelectTrigger className="w-full">
                                <SelectValue />
                            </SelectTrigger>
                            <SelectContent>
                                <SelectItem value={DEFAULT_SEND_ROUTE_VALUE}>Use channel default</SelectItem>
                                {connectionOptions.map((option) => (
                                    <SelectItem key={option.value} value={option.value}>
                                        {option.label}
                                    </SelectItem>
                                ))}
                            </SelectContent>
                        </Select>
                    </Field>
                    {channel === 'email' ? (
                        <>
                            <Field label="Subject" htmlFor="tpl-subject" error={fieldMessage(error, 'subject')}>
                                <Input
                                    id="tpl-subject"
                                    value={subject}
                                    onChange={(event) => setSubject(event.target.value)}
                                    maxLength={500}
                                    required
                                />
                            </Field>
                            <div className="grid grid-cols-1 gap-3 sm:grid-cols-3">
                                <Field
                                    label="From email (optional)"
                                    htmlFor="tpl-from-email"
                                    error={fieldMessage(error, 'from_email')}
                                >
                                    <Input
                                        id="tpl-from-email"
                                        type="email"
                                        value={fromEmail}
                                        onChange={(event) => setFromEmail(event.target.value)}
                                    />
                                </Field>
                                <Field
                                    label="From name (optional)"
                                    htmlFor="tpl-from-name"
                                    error={fieldMessage(error, 'from_name')}
                                >
                                    <Input
                                        id="tpl-from-name"
                                        value={fromName}
                                        onChange={(event) => setFromName(event.target.value)}
                                    />
                                </Field>
                                <Field
                                    label="Reply-to (optional)"
                                    htmlFor="tpl-reply-to"
                                    error={fieldMessage(error, 'reply_to')}
                                >
                                    <Input
                                        id="tpl-reply-to"
                                        type="email"
                                        value={replyTo}
                                        onChange={(event) => setReplyTo(event.target.value)}
                                    />
                                </Field>
                            </div>
                        </>
                    ) : null}
                    <Field
                        label={
                            channel === 'email' ? 'Body (HTML/text)' : channel === 'sms' ? 'Body (SMS text)' : 'Body'
                        }
                        htmlFor="tpl-body"
                        error={fieldMessage(error, 'body')}
                    >
                        <Textarea
                            id="tpl-body"
                            value={body}
                            onChange={(event) => setBody(event.target.value)}
                            rows={8}
                            className="resize-y"
                            required
                        />
                    </Field>
                    <ProblemAlert error={error} />
                    <DialogFooter>
                        <Button type="button" variant="outline" onClick={() => onOpenChange(false)} disabled={busy}>
                            Cancel
                        </Button>
                        <Button type="submit" disabled={busy || !name.trim() || !body.trim()}>
                            {busy ? 'Creating…' : 'Create template'}
                        </Button>
                    </DialogFooter>
                </form>
            </DialogContent>
        </Dialog>
    );
}

export default function Sends({ sends, filters }: Props) {
    const { csrf, canManage } = usePermissions();
    const [tab, setTab] = React.useState('sends');
    const [expanded, setExpanded] = React.useState<ReadonlySet<string>>(new Set());
    const [templates, setTemplates] = React.useState<TemplateRecord[] | null>(null);
    const [templatesError, setTemplatesError] = React.useState<ApiErrorInfo | null>(null);
    const [templateFormOpen, setTemplateFormOpen] = React.useState(false);
    const [previewOpen, setPreviewOpen] = React.useState(false);
    const [previewTemplateId, setPreviewTemplateId] = React.useState('');
    const [previewDataText, setPreviewDataText] = React.useState('{}');
    const [previewDataError, setPreviewDataError] = React.useState<string | null>(null);
    const [previewResult, setPreviewResult] = React.useState<PreviewResult | null>(null);
    const [previewError, setPreviewError] = React.useState<ApiErrorInfo | null>(null);
    const [previewBusy, setPreviewBusy] = React.useState(false);

    const [sendOpen, setSendOpen] = React.useState(false);
    const [sendUserId, setSendUserId] = React.useState('');
    const [sendTemplateId, setSendTemplateId] = React.useState('');
    const [sendChannel, setSendChannel] = React.useState<DirectSendChannel>('email');
    const [sendRouteSelection, setSendRouteSelection] = React.useState(DEFAULT_SEND_ROUTE_VALUE);
    const [sendDataText, setSendDataText] = React.useState('{}');
    const [sendDataError, setSendDataError] = React.useState<string | null>(null);
    const [sendIdemKey, setSendIdemKey] = React.useState('');
    const [sendError, setSendError] = React.useState<ApiErrorInfo | null>(null);
    const [sendBusy, setSendBusy] = React.useState(false);

    const [directories, setDirectories] = React.useState<Partial<Record<DirectSendChannel, SendChannelDirectory>>>({});
    const [directoryLoading, setDirectoryLoading] = React.useState(true);
    const [directoryError, setDirectoryError] = React.useState<ApiErrorInfo | null>(null);

    const loadTemplates = React.useCallback(async () => {
        const result = await apiGet<PageList<TemplateRecord>>('/v1/templates?limit=200', { quiet: true });
        if (result.ok && result.data) {
            setTemplates(result.data.data);
            setTemplatesError(null);
        } else {
            setTemplatesError(result.error);
        }
    }, []);

    React.useEffect(() => {
        void loadTemplates();
    }, [loadTemplates]);

    React.useEffect(() => {
        let cancelled = false;
        const loadDirectories = async () => {
            setDirectoryLoading(true);
            const results = await Promise.all(
                DIRECT_SEND_CHANNELS.map(async (channel) => {
                    const [providersRes, connectionsRes] = await Promise.all([
                        apiGet<ChannelProviderCatalog>(`/v1/channels/${encodeURIComponent(channel)}/providers`, {
                            quiet: true,
                        }),
                        apiGet<ChannelConnectionList>(
                            `/v1/channels/${encodeURIComponent(channel)}/connections?include_disabled=1`,
                            { quiet: true },
                        ),
                    ]);
                    return { channel, providersRes, connectionsRes };
                }),
            );
            if (cancelled) {
                return;
            }
            const next: Partial<Record<DirectSendChannel, SendChannelDirectory>> = {};
            let firstError: ApiErrorInfo | null = null;
            for (const { channel, providersRes, connectionsRes } of results) {
                next[channel] = {
                    manifests: providersRes.ok ? (providersRes.data?.data ?? []) : [],
                    connections: connectionsRes.ok ? (connectionsRes.data?.data ?? []) : [],
                };
                const error = providersRes.error ?? connectionsRes.error;
                if (!firstError && error) {
                    firstError = error;
                }
            }
            setDirectories(next);
            setDirectoryError(firstError);
            setDirectoryLoading(false);
        };
        void loadDirectories();
        return () => {
            cancelled = true;
        };
    }, []);

    const toggle = (messageId: string) => {
        setExpanded((prev) => {
            const next = new Set(prev);
            if (next.has(messageId)) {
                next.delete(messageId);
            } else {
                next.add(messageId);
            }
            return next;
        });
    };

    const openSend = () => {
        setSendUserId('');
        setSendTemplateId('');
        setSendChannel('email');
        setSendRouteSelection(DEFAULT_SEND_ROUTE_VALUE);
        setSendDataText('{}');
        setSendDataError(null);
        setSendIdemKey('');
        setSendError(null);
        setSendOpen(true);
    };

    const submitSend = async (event: React.FormEvent) => {
        event.preventDefault();
        setSendError(null);
        const userId = sendUserId.trim();
        if (!USER_ID_RE.test(userId)) {
            setSendError({
                detail: 'user_id must look like usr_ followed by 32 lowercase hex characters.',
                code: 'invalid_payload',
            });
            return;
        }
        if (!sendTemplateId) {
            setSendError({ detail: 'Select a template.', code: 'invalid_payload' });
            return;
        }
        const parsed = parseJsonText(sendDataText);
        if (!parsed.ok) {
            setSendDataError(parsed.error);
            return;
        }
        if (parsed.value === null || typeof parsed.value !== 'object' || Array.isArray(parsed.value)) {
            setSendDataError('Template data must be a JSON object.');
            return;
        }
        setSendDataError(null);
        setSendBusy(true);
        const headers: Record<string, string> = {};
        if (sendIdemKey.trim()) {
            headers['Idempotency-Key'] = sendIdemKey.trim();
        }
        const result = await apiPost<SendRecord>(
            '/v1/messages/send',
            buildSendMessagePayload({
                userId,
                templateId: sendTemplateId,
                channel: sendChannel,
                data: parsed.value as Record<string, unknown>,
                route: sendRouteSelection,
            }),
            { csrf, quiet: true, headers },
        );
        setSendBusy(false);
        if (result.ok) {
            toast.success('Message accepted for delivery.');
            setSendOpen(false);
            router.reload();
        } else {
            setSendError(result.error);
        }
    };

    const submitPreview = async (event: React.FormEvent) => {
        event.preventDefault();
        setPreviewError(null);
        const parsed = parseJsonText(previewDataText);
        if (!parsed.ok) {
            setPreviewDataError(parsed.error);
            return;
        }
        setPreviewDataError(null);
        setPreviewBusy(true);
        const result = await apiPost<PreviewResult>(
            `/v1/templates/${previewTemplateId}/preview`,
            { data: parsed.value },
            { csrf, quiet: true },
        );
        setPreviewBusy(false);
        if (result.ok && result.data) {
            setPreviewResult(result.data);
        } else {
            setPreviewError(result.error);
            setPreviewResult(null);
        }
    };

    const openPreview = (templateId: string) => {
        setPreviewTemplateId(templateId);
        setPreviewDataText('{}');
        setPreviewDataError(null);
        setPreviewResult(null);
        setPreviewError(null);
        setPreviewOpen(true);
    };

    const selectedSendTemplate = templates?.find((t) => t.template_id === sendTemplateId);
    const previewTemplate = templates?.find((t) => t.template_id === previewTemplateId);
    const sendDirectory = directories[sendChannel];
    const sendProviderOptions = sendProviderOverrideOptions(sendDirectory);
    const sendConnectionOptions = sendConnectionOverrideOptions(sendDirectory);
    const parsedRouteSelection = parseSendRouteSelection(sendRouteSelection);
    const routeOptionsItems = {
        [DEFAULT_SEND_ROUTE_VALUE]: 'Use channel default',
        ...Object.fromEntries(sendProviderOptions.map((option) => [option.value, option.label])),
        ...Object.fromEntries(sendConnectionOptions.map((option) => [option.value, option.label])),
    };
    const selectedRouteLabel = routeOptionsItems[sendRouteSelection as keyof typeof routeOptionsItems];
    const legacySendFilter = isLegacySendChannelFilter(filters?.channel);

    return (
        <DashboardLayout>
            <Head title="Sends" />
            <PageHeader title="Sends" description="Send ledger, message API and templates.">
                {canManage ? (
                    <Button type="button" onClick={openSend}>
                        <PaperPlaneTiltIcon data-icon="inline-start" aria-hidden="true" /> Send message
                    </Button>
                ) : null}
            </PageHeader>

            <Tabs value={tab} onValueChange={setTab}>
                <TabsList aria-label="Sends sections" className="mb-4">
                    <TabsTrigger value="sends">Send log</TabsTrigger>
                    <TabsTrigger value="templates">Templates</TabsTrigger>
                </TabsList>

                <TabsContent value="sends">
                    <form method="get" action="/sends" className="mb-4 flex flex-wrap items-end gap-3">
                        <div className="space-y-1">
                            <Label htmlFor="sends-user">User ID</Label>
                            <Input
                                id="sends-user"
                                name="user_id"
                                defaultValue={filters?.user_id ?? ''}
                                placeholder="usr_…"
                                className="w-60 font-mono text-xs"
                            />
                        </div>
                        <div className="space-y-1.5">
                            <Label htmlFor="sends-status">Status</Label>
                            <Select
                                id="sends-status"
                                name="status"
                                defaultValue={filters?.status ?? ''}
                                items={{ '': 'All statuses' }}
                            >
                                <SelectTrigger className="w-44">
                                    <SelectValue />
                                </SelectTrigger>
                                <SelectContent>
                                    <SelectItem value="">All statuses</SelectItem>
                                    {LEDGER_STATUSES.map((status) => (
                                        <SelectItem key={status} value={status}>
                                            {status}
                                        </SelectItem>
                                    ))}
                                </SelectContent>
                            </Select>
                        </div>
                        <div className="space-y-1.5">
                            <Label htmlFor="sends-channel">Channel</Label>
                            <Select
                                id="sends-channel"
                                name="channel"
                                defaultValue={normalizeSendChannelFilter(filters?.channel)}
                                items={{
                                    '': 'All channels',
                                    ...Object.fromEntries(
                                        SEND_CHANNEL_FILTER_OPTIONS.map((option) => [option.value, option.label]),
                                    ),
                                }}
                            >
                                <SelectTrigger className="w-40">
                                    <SelectValue />
                                </SelectTrigger>
                                <SelectContent>
                                    <SelectItem value="">All channels</SelectItem>
                                    {SEND_CHANNEL_FILTER_OPTIONS.map((option) => (
                                        <SelectItem key={option.value} value={option.value}>
                                            {option.label}
                                        </SelectItem>
                                    ))}
                                </SelectContent>
                            </Select>
                        </div>
                        <div className="space-y-1">
                            <Label htmlFor="sends-journey">Journey ID</Label>
                            <Input
                                id="sends-journey"
                                name="journey_id"
                                defaultValue={filters?.journey_id ?? ''}
                                className="w-56 font-mono text-xs"
                            />
                        </div>
                        <div className="space-y-1">
                            <Label htmlFor="sends-run">Run ID</Label>
                            <Input
                                id="sends-run"
                                name="run_id"
                                defaultValue={filters?.run_id ?? ''}
                                className="w-56 font-mono text-xs"
                            />
                        </div>
                        <Button type="submit" variant="outline" size="sm">
                            Filter
                        </Button>
                    </form>
                    {legacySendFilter ? (
                        <p role="status" className="mb-4 text-xs text-muted-foreground">
                            This link uses the retired combined in-app &amp; webhook filter. Results include both
                            channels; choose a single channel to narrow them.
                        </p>
                    ) : null}

                    {sends.data.length === 0 ? (
                        <EmptyState title="No sends" message="No messages match this filter." />
                    ) : (
                        <>
                            <Table>
                                <caption className="sr-only">Send log</caption>
                                <TableHeader>
                                    <TableRow>
                                        <TableHead scope="col" className="hidden sm:table-cell">
                                            Created
                                        </TableHead>
                                        <TableHead scope="col" className="hidden sm:table-cell">
                                            Channel
                                        </TableHead>
                                        <TableHead scope="col" className="hidden sm:table-cell">
                                            Origin
                                        </TableHead>
                                        <TableHead scope="col">Status</TableHead>
                                        <TableHead scope="col" className="hidden sm:table-cell">
                                            Provider
                                        </TableHead>
                                        <TableHead scope="col" className="hidden sm:table-cell">
                                            Attempts
                                        </TableHead>
                                        <TableHead scope="col" className="w-px">
                                            <span className="sr-only">Details</span>
                                        </TableHead>
                                    </TableRow>
                                </TableHeader>
                                <TableBody>
                                    {sends.data.map((send) => {
                                        const open = expanded.has(send.message_id);
                                        const rowDirectory = isDirectSendChannel(send.channel)
                                            ? directories[send.channel]
                                            : undefined;
                                        const display = resolveSendProviderDisplay(
                                            send,
                                            rowDirectory?.manifests,
                                            rowDirectory?.connections,
                                        );
                                        return (
                                            <React.Fragment key={send.message_id}>
                                                <TableRow>
                                                    <TableCell className="hidden sm:table-cell">
                                                        <Ts value={send.created_at} />
                                                    </TableCell>
                                                    <TableCell className="hidden sm:table-cell">
                                                        {channelLabel(send.channel)}
                                                    </TableCell>
                                                    <TableCell className="hidden sm:table-cell">
                                                        {send.origin ?? '—'}
                                                    </TableCell>
                                                    <TableCell className="min-w-0 align-top whitespace-normal">
                                                        <div className="flex min-w-0 flex-col gap-1">
                                                            <StatusBadge value={send.status} />
                                                            <div className="flex flex-wrap items-center gap-x-2 text-xs text-muted-foreground sm:hidden">
                                                                <span>{channelLabel(send.channel)}</span>
                                                                <span aria-hidden="true">·</span>
                                                                <Ts value={send.created_at} />
                                                                {display.providerKey || display.connectionName ? (
                                                                    <>
                                                                        <span aria-hidden="true">·</span>
                                                                        <span className="truncate">
                                                                            {display.providerName}
                                                                            {display.connectionName
                                                                                ? ` · ${display.connectionName}`
                                                                                : ''}
                                                                        </span>
                                                                    </>
                                                                ) : null}
                                                            </div>
                                                            <SendReason record={send} />
                                                        </div>
                                                    </TableCell>
                                                    <TableCell className="hidden sm:table-cell">
                                                        <SendProviderCell display={display} />
                                                    </TableCell>
                                                    <TableCell className="hidden sm:table-cell">
                                                        {send.attempts ?? 0}
                                                    </TableCell>
                                                    <TableCell className="w-px align-top text-right">
                                                        <Button
                                                            type="button"
                                                            variant="ghost"
                                                            size="sm"
                                                            onClick={() => toggle(send.message_id)}
                                                            aria-expanded={open}
                                                        >
                                                            {open ? 'Hide' : 'Details'}
                                                        </Button>
                                                    </TableCell>
                                                </TableRow>
                                                {open ? (
                                                    <TableRow>
                                                        <TableCell colSpan={7} className="whitespace-normal">
                                                            <dl className="grid grid-cols-1 gap-x-6 gap-y-3 text-xs sm:grid-cols-2 lg:grid-cols-3">
                                                                <div className="min-w-0">
                                                                    <dt className="text-muted-foreground">
                                                                        Message ID
                                                                    </dt>
                                                                    <dd
                                                                        title={send.message_id}
                                                                        className="mt-0.5 break-all font-mono"
                                                                    >
                                                                        {send.message_id}
                                                                    </dd>
                                                                </div>
                                                                <div className="min-w-0">
                                                                    <dt className="text-muted-foreground">
                                                                        Idempotency key
                                                                    </dt>
                                                                    <dd className="mt-0.5 break-all font-mono">
                                                                        {send.idempotency_key ?? '—'}
                                                                    </dd>
                                                                </div>
                                                                <div className="min-w-0">
                                                                    <dt className="text-muted-foreground">
                                                                        Provider message ID
                                                                    </dt>
                                                                    <dd className="mt-0.5 break-all font-mono">
                                                                        {send.provider_message_id ?? '—'}
                                                                    </dd>
                                                                </div>
                                                                <div className="min-w-0">
                                                                    <dt className="text-muted-foreground">
                                                                        Recipient hash
                                                                    </dt>
                                                                    <dd className="mt-0.5 break-all font-mono">
                                                                        <span title={send.recipient_hash ?? undefined}>
                                                                            {truncHash(send.recipient_hash)}
                                                                        </span>{' '}
                                                                        <span className="font-sans text-muted-foreground">
                                                                            (hash only)
                                                                        </span>
                                                                    </dd>
                                                                </div>
                                                                <div className="min-w-0">
                                                                    <dt className="text-muted-foreground">Profile</dt>
                                                                    <dd className="mt-0.5 break-all font-mono">
                                                                        {send.user_id ? (
                                                                            <Link
                                                                                href={`/profiles/${send.user_id}`}
                                                                                className="underline-offset-4 hover:underline"
                                                                            >
                                                                                {send.user_id}
                                                                            </Link>
                                                                        ) : (
                                                                            '—'
                                                                        )}
                                                                    </dd>
                                                                </div>
                                                                <div className="min-w-0">
                                                                    <dt className="text-muted-foreground">Journey</dt>
                                                                    <dd className="mt-0.5">
                                                                        <ShortId value={send.journey_id} />
                                                                    </dd>
                                                                </div>
                                                                <div className="min-w-0">
                                                                    <dt className="text-muted-foreground">Run</dt>
                                                                    <dd className="mt-0.5">
                                                                        <ShortId value={send.run_id} />
                                                                    </dd>
                                                                </div>
                                                                <div className="min-w-0">
                                                                    <dt className="text-muted-foreground">Origin</dt>
                                                                    <dd className="mt-0.5">{send.origin ?? '—'}</dd>
                                                                </div>
                                                                <div className="min-w-0">
                                                                    <dt className="text-muted-foreground">Provider</dt>
                                                                    <dd className="mt-0.5">
                                                                        <SendProviderCell display={display} />
                                                                    </dd>
                                                                </div>
                                                                <div className="min-w-0">
                                                                    <dt className="text-muted-foreground">
                                                                        Connection
                                                                    </dt>
                                                                    <dd className="mt-0.5 break-all font-mono">
                                                                        {display.connectionName ??
                                                                            display.connectionId ??
                                                                            '—'}
                                                                    </dd>
                                                                </div>
                                                                <div className="min-w-0">
                                                                    <dt className="text-muted-foreground">Attempts</dt>
                                                                    <dd className="mt-0.5">{send.attempts ?? 0}</dd>
                                                                </div>
                                                                <div className="min-w-0">
                                                                    <dt className="text-muted-foreground">
                                                                        Next attempt
                                                                    </dt>
                                                                    <dd className="mt-0.5">
                                                                        <Ts value={send.scheduled_at} />
                                                                    </dd>
                                                                </div>
                                                                <div className="min-w-0">
                                                                    <dt className="text-muted-foreground">
                                                                        First attempt
                                                                    </dt>
                                                                    <dd className="mt-0.5">
                                                                        <Ts value={send.sent_at} />
                                                                    </dd>
                                                                </div>
                                                                <div className="min-w-0">
                                                                    <dt className="text-muted-foreground">
                                                                        Provider accepted
                                                                    </dt>
                                                                    <dd className="mt-0.5">
                                                                        <Ts value={send.accepted_at} />
                                                                    </dd>
                                                                </div>
                                                                <div className="min-w-0">
                                                                    <dt className="text-muted-foreground">
                                                                        Delivery confirmed
                                                                    </dt>
                                                                    <dd className="mt-0.5">
                                                                        <Ts value={send.delivered_at} />
                                                                    </dd>
                                                                </div>
                                                                <div className="min-w-0">
                                                                    <dt className="text-muted-foreground">Bounced</dt>
                                                                    <dd className="mt-0.5">
                                                                        <Ts value={send.bounced_at} />
                                                                    </dd>
                                                                </div>
                                                                <div className="min-w-0">
                                                                    <dt className="text-muted-foreground">Failed</dt>
                                                                    <dd className="mt-0.5">
                                                                        <Ts value={send.failed_at} />
                                                                    </dd>
                                                                </div>
                                                            </dl>
                                                            <div className="mt-2">
                                                                <JsonView value={send.metadata} label="Metadata JSON" />
                                                            </div>
                                                        </TableCell>
                                                    </TableRow>
                                                ) : null}
                                            </React.Fragment>
                                        );
                                    })}
                                </TableBody>
                            </Table>
                            <NextPage nextCursor={sends.next_cursor} />
                        </>
                    )}
                </TabsContent>

                <TabsContent value="templates">
                    <Card>
                        <CardHeader>
                            <div className="flex flex-wrap items-center justify-between gap-2">
                                <div>
                                    <CardTitle>Templates</CardTitle>
                                    <CardDescription>
                                        Versioned message templates used by journeys and the message send API.
                                    </CardDescription>
                                </div>
                                {canManage ? (
                                    <Button type="button" size="sm" onClick={() => setTemplateFormOpen(true)}>
                                        <PlusIcon data-icon="inline-start" aria-hidden="true" /> New template
                                    </Button>
                                ) : null}
                            </div>
                        </CardHeader>
                        <CardContent>
                            <ProblemAlert error={templatesError} />
                            {templates === null ? (
                                <p className="text-sm text-muted-foreground">Loading templates…</p>
                            ) : templates.length === 0 ? (
                                <EmptyState
                                    title="No templates yet"
                                    message={
                                        canManage
                                            ? 'Create a template for email, SMS, push or in-app messages to preview it and use it from journeys or the send API.'
                                            : 'No templates have been created yet.'
                                    }
                                />
                            ) : (
                                <Table>
                                    <caption className="sr-only">Templates</caption>
                                    <TableHeader>
                                        <TableRow>
                                            <TableHead scope="col">Name</TableHead>
                                            <TableHead scope="col">Channel</TableHead>
                                            <TableHead scope="col">Status</TableHead>
                                            <TableHead scope="col">Version</TableHead>
                                            <TableHead scope="col">Subject</TableHead>
                                            <TableHead scope="col">Created</TableHead>
                                            <TableHead scope="col">
                                                <span className="sr-only">Actions</span>
                                            </TableHead>
                                        </TableRow>
                                    </TableHeader>
                                    <TableBody>
                                        {templates.map((template) => (
                                            <TableRow key={template.template_id}>
                                                <TableCell className="font-medium">{template.name}</TableCell>
                                                <TableCell>{channelLabel(template.channel)}</TableCell>
                                                <TableCell>
                                                    <StatusBadge value={template.status} />
                                                </TableCell>
                                                <TableCell>{template.version}</TableCell>
                                                <TableCell className="max-w-xs truncate text-xs text-muted-foreground">
                                                    {template.subject ?? '—'}
                                                </TableCell>
                                                <TableCell>
                                                    <Ts value={template.created_at} />
                                                </TableCell>
                                                <TableCell>
                                                    <Button
                                                        type="button"
                                                        size="sm"
                                                        variant="outline"
                                                        onClick={() => openPreview(template.template_id)}
                                                    >
                                                        Preview
                                                    </Button>
                                                </TableCell>
                                            </TableRow>
                                        ))}
                                    </TableBody>
                                </Table>
                            )}
                        </CardContent>
                    </Card>
                </TabsContent>
            </Tabs>

            <TemplateFormDialog
                open={templateFormOpen}
                onOpenChange={setTemplateFormOpen}
                csrf={csrf}
                directories={directories}
                directoryLoading={directoryLoading}
                directoryError={directoryError}
                onCreated={() => {
                    setTab('templates');
                    void loadTemplates();
                }}
            />

            <Dialog open={sendOpen} onOpenChange={setSendOpen}>
                <DialogContent className="sm:max-w-xl">
                    <DialogHeader>
                        <DialogTitle>Send message</DialogTitle>
                        <DialogDescription>
                            Sends a template message to one profile via the send API for email, SMS, push or in-app
                            messages (policy gate and suppression checks apply). Webhook is event destination delivery,
                            not a direct-send channel.
                        </DialogDescription>
                    </DialogHeader>
                    <form onSubmit={submitSend} className="space-y-4">
                        <Field label="User ID" htmlFor="send-user" error={fieldMessage(sendError, 'user_id')}>
                            <Input
                                id="send-user"
                                value={sendUserId}
                                onChange={(event) => setSendUserId(event.target.value)}
                                placeholder="usr_…"
                                className="font-mono text-xs"
                                required
                            />
                        </Field>
                        <Field label="Template" htmlFor="send-template" error={fieldMessage(sendError, 'template_id')}>
                            <Select
                                id="send-template"
                                value={sendTemplateId}
                                onValueChange={(value) => {
                                    const id = value;
                                    setSendTemplateId(id ?? '');
                                    const found = templates?.find((t) => t.template_id === id);
                                    if (found) {
                                        setSendChannel(directSendChannelFrom(found.channel));
                                        setSendRouteSelection(DEFAULT_SEND_ROUTE_VALUE);
                                    }
                                }}
                                required
                                items={{
                                    '': 'Select a template…',
                                    ...Object.fromEntries(
                                        (templates ?? []).map((template) => [
                                            template.template_id,
                                            `${template.name} (${channelLabel(template.channel)}${template.subject ? ` — ${template.subject}` : ''})`,
                                        ]),
                                    ),
                                }}
                            >
                                <SelectTrigger className="w-full">
                                    <SelectValue />
                                </SelectTrigger>
                                <SelectContent>
                                    <SelectItem value="">Select a template…</SelectItem>
                                    {(templates ?? []).map((template) => (
                                        <SelectItem key={template.template_id} value={template.template_id}>
                                            {template.name} ({channelLabel(template.channel)}
                                            {template.subject ? ` — ${template.subject}` : ''})
                                        </SelectItem>
                                    ))}
                                </SelectContent>
                            </Select>
                        </Field>
                        {selectedSendTemplate ? (
                            <p className="text-xs text-muted-foreground">
                                Channel <code className="font-mono">{channelLabel(selectedSendTemplate.channel)}</code>{' '}
                                · Template ID{' '}
                                <code className="break-all font-mono">{selectedSendTemplate.template_id}</code>
                            </p>
                        ) : null}
                        <Field
                            label="Channel"
                            htmlFor="send-channel"
                            error={fieldMessage(sendError, 'channel')}
                            hint={
                                selectedSendTemplate ? 'Must match the template channel.' : 'Direct-send channels only.'
                            }
                        >
                            <Select
                                id="send-channel"
                                value={sendChannel}
                                onValueChange={(value) => {
                                    setSendChannel(directSendChannelFrom(value));
                                    setSendRouteSelection(DEFAULT_SEND_ROUTE_VALUE);
                                }}
                                items={Object.fromEntries(
                                    DIRECT_SEND_CHANNEL_OPTIONS.map((option) => [option.value, option.label]),
                                )}
                            >
                                <SelectTrigger className="w-full">
                                    <SelectValue />
                                </SelectTrigger>
                                <SelectContent>
                                    {DIRECT_SEND_CHANNEL_OPTIONS.map((option) => (
                                        <SelectItem key={option.value} value={option.value}>
                                            {option.label}
                                        </SelectItem>
                                    ))}
                                </SelectContent>
                            </Select>
                        </Field>
                        <Field
                            label="Provider / connection override"
                            htmlFor="send-route"
                            error={fieldMessage(sendError, 'provider_key') ?? fieldMessage(sendError, 'connection_id')}
                            hint={
                                directoryLoading
                                    ? 'Loading channel connections…'
                                    : directoryError
                                      ? 'Provider directory could not be loaded; the channel default route will be used.'
                                      : sendRouteGuidance(parsedRouteSelection, selectedRouteLabel)
                            }
                        >
                            <Select
                                id="send-route"
                                value={sendRouteSelection}
                                onValueChange={(value) => setSendRouteSelection(value ?? DEFAULT_SEND_ROUTE_VALUE)}
                                items={routeOptionsItems}
                            >
                                <SelectTrigger className="w-full">
                                    <SelectValue />
                                </SelectTrigger>
                                <SelectContent>
                                    <SelectItem value={DEFAULT_SEND_ROUTE_VALUE}>Use channel default</SelectItem>
                                    {sendProviderOptions.length > 0 ? (
                                        <SelectGroup>
                                            <SelectLabel>
                                                Provider override (fallback stays within provider)
                                            </SelectLabel>
                                            {sendProviderOptions.map((option) => (
                                                <SelectItem key={option.value} value={option.value}>
                                                    {option.label}
                                                </SelectItem>
                                            ))}
                                        </SelectGroup>
                                    ) : null}
                                    {sendConnectionOptions.length > 0 ? (
                                        <SelectGroup>
                                            <SelectLabel>Connection pin (no fallback)</SelectLabel>
                                            {sendConnectionOptions.map((option) => (
                                                <SelectItem key={option.value} value={option.value}>
                                                    {option.label}
                                                </SelectItem>
                                            ))}
                                        </SelectGroup>
                                    ) : null}
                                </SelectContent>
                            </Select>
                        </Field>
                        <Field
                            label="Template data (JSON object)"
                            htmlFor="send-data"
                            error={sendDataError ?? fieldMessage(sendError, 'data')}
                        >
                            <JsonEditor id="send-data" value={sendDataText} onChange={setSendDataText} rows={5} />
                        </Field>
                        <Field
                            label="Idempotency key (optional)"
                            htmlFor="send-idem"
                            hint="Leave empty to let the server generate one. Same key + same body replays the accepted message."
                            error={fieldMessage(sendError, 'Idempotency-Key')}
                        >
                            <Input
                                id="send-idem"
                                value={sendIdemKey}
                                onChange={(event) => setSendIdemKey(event.target.value)}
                                className="font-mono text-xs"
                            />
                        </Field>
                        <ProblemAlert error={sendError} />
                        <DialogFooter>
                            <Button
                                type="button"
                                variant="outline"
                                onClick={() => setSendOpen(false)}
                                disabled={sendBusy}
                            >
                                Cancel
                            </Button>
                            <Button type="submit" disabled={sendBusy || !sendUserId.trim() || !sendTemplateId}>
                                {sendBusy ? 'Sending…' : 'Send message'}
                            </Button>
                        </DialogFooter>
                    </form>
                </DialogContent>
            </Dialog>

            <Dialog open={previewOpen} onOpenChange={setPreviewOpen}>
                <DialogContent className="sm:max-w-xl">
                    <DialogHeader>
                        <DialogTitle>Preview template{previewTemplate ? `: ${previewTemplate.name}` : ''}</DialogTitle>
                        <DialogDescription>
                            Renders the template with sample variables. Missing variables are reported.
                        </DialogDescription>
                    </DialogHeader>
                    <form onSubmit={submitPreview} className="space-y-4">
                        <Field label="Variables (JSON object)" htmlFor="preview-data" error={previewDataError}>
                            <JsonEditor
                                id="preview-data"
                                value={previewDataText}
                                onChange={setPreviewDataText}
                                rows={6}
                            />
                        </Field>
                        {previewResult ? (
                            <div className="space-y-2 rounded-md border bg-muted/40 p-3 text-sm">
                                {previewResult.subject != null ? (
                                    <div>
                                        <p className="text-xs font-medium uppercase text-muted-foreground">Subject</p>
                                        <p className="mt-0.5">{previewResult.subject}</p>
                                    </div>
                                ) : null}
                                <div>
                                    <p className="text-xs font-medium uppercase text-muted-foreground">Body</p>
                                    <pre className="mt-0.5 max-h-60 overflow-auto whitespace-pre-wrap break-words font-sans text-sm">
                                        {previewResult.body}
                                    </pre>
                                </div>
                                {(previewResult.missing_variables?.length ?? 0) > 0 ? (
                                    <p className="text-xs text-destructive">
                                        Missing variables: {(previewResult.missing_variables ?? []).join(', ')}
                                    </p>
                                ) : null}
                            </div>
                        ) : null}
                        <ProblemAlert error={previewError} />
                        <DialogFooter>
                            <Button
                                type="button"
                                variant="outline"
                                onClick={() => setPreviewOpen(false)}
                                disabled={previewBusy}
                            >
                                Close
                            </Button>
                            <Button type="submit" disabled={previewBusy || !previewTemplateId}>
                                {previewBusy ? 'Rendering…' : 'Render preview'}
                            </Button>
                        </DialogFooter>
                    </form>
                </DialogContent>
            </Dialog>
        </DashboardLayout>
    );
}
