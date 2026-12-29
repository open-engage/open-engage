import * as React from 'react';

import { Head, Link, router } from '@inertiajs/react';
import { PaperPlaneTiltIcon, PlusIcon } from '@phosphor-icons/react';
import { toast } from '../../lib/toast';

import DashboardLayout from '../../layouts/DashboardLayout';
import { apiGet, apiPost } from '../../lib/api';
import type { ApiErrorInfo } from '../../lib/api';
import { usePermissions } from '../../lib/session';
import type { PageList, SendRecord, SessionInfo, TemplateRecord } from '../../lib/types';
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
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '../../components/ui/select';
import { Textarea } from '../../components/ui/textarea';
import { EmptyState, JsonView, NextPage, PageHeader, ShortId, StatusBadge, Ts } from '../../components/shared';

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
    onCreated,
}: {
    open: boolean;
    onOpenChange: (open: boolean) => void;
    csrf: string | null;
    onCreated: () => void;
}) {
    const [name, setName] = React.useState('');
    const [channel, setChannel] = React.useState<'email' | 'sms'>('email');
    const [subject, setSubject] = React.useState('');
    const [body, setBody] = React.useState('');
    const [fromEmail, setFromEmail] = React.useState('');
    const [fromName, setFromName] = React.useState('');
    const [replyTo, setReplyTo] = React.useState('');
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
            setError(null);
        }
    }, [open]);

    const submit = async (event: React.FormEvent) => {
        event.preventDefault();
        setError(null);
        const payload: Record<string, unknown> = {
            name: name.trim(),
            channel,
            body,
        };
        if (channel === 'email') {
            payload.subject = subject.trim();
            if (fromEmail.trim()) payload.from_email = fromEmail.trim();
            if (fromName.trim()) payload.from_name = fromName.trim();
            if (replyTo.trim()) payload.reply_to = replyTo.trim();
        }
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
                        Templates render Liquid-style variables from the root context: <code className="font-mono">{'{{ data.first_name }}'}</code>, <code className="font-mono">{'{{ profile.user_id }}'}</code>, <code className="font-mono">{'{{ event.type }}'}</code>. Email templates require a subject.
                    </DialogDescription>
                </DialogHeader>
                <form onSubmit={submit} className="space-y-4">
                    <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
                        <Field label="Name" htmlFor="tpl-name" error={fieldMessage(error, 'name')}>
                            <Input id="tpl-name" value={name} onChange={(event) => setName(event.target.value)} maxLength={200} required />
                        </Field>
                        <Field label="Channel" htmlFor="tpl-channel" error={fieldMessage(error, 'channel')}>
                            <Select id="tpl-channel" value={channel} onValueChange={(value) => setChannel(value === 'sms' ? 'sms' : 'email')}>
                                <SelectTrigger className="w-full">
                                    <SelectValue />
                                </SelectTrigger>
                                <SelectContent>
                                    <SelectItem value="email">email</SelectItem>
                                    <SelectItem value="sms">sms</SelectItem>
                                </SelectContent>
                            </Select>
                        </Field>
                    </div>
                    {channel === 'email' ? (
                        <>
                            <Field label="Subject" htmlFor="tpl-subject" error={fieldMessage(error, 'subject')}>
                                <Input id="tpl-subject" value={subject} onChange={(event) => setSubject(event.target.value)} maxLength={500} required />
                            </Field>
                            <div className="grid grid-cols-1 gap-3 sm:grid-cols-3">
                                <Field label="From email (optional)" htmlFor="tpl-from-email" error={fieldMessage(error, 'from_email')}>
                                    <Input id="tpl-from-email" type="email" value={fromEmail} onChange={(event) => setFromEmail(event.target.value)} />
                                </Field>
                                <Field label="From name (optional)" htmlFor="tpl-from-name" error={fieldMessage(error, 'from_name')}>
                                    <Input id="tpl-from-name" value={fromName} onChange={(event) => setFromName(event.target.value)} />
                                </Field>
                                <Field label="Reply-to (optional)" htmlFor="tpl-reply-to" error={fieldMessage(error, 'reply_to')}>
                                    <Input id="tpl-reply-to" type="email" value={replyTo} onChange={(event) => setReplyTo(event.target.value)} />
                                </Field>
                            </div>
                        </>
                    ) : null}
                    <Field label={channel === 'email' ? 'Body (HTML/text)' : 'Body (SMS text)'} htmlFor="tpl-body" error={fieldMessage(error, 'body')}>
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
    const [sendChannel, setSendChannel] = React.useState<'email' | 'sms'>('email');
    const [sendDataText, setSendDataText] = React.useState('{}');
    const [sendDataError, setSendDataError] = React.useState<string | null>(null);
    const [sendIdemKey, setSendIdemKey] = React.useState('');
    const [sendError, setSendError] = React.useState<ApiErrorInfo | null>(null);
    const [sendBusy, setSendBusy] = React.useState(false);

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
            setSendError({ detail: 'user_id must look like usr_ followed by 32 lowercase hex characters.', code: 'invalid_payload' });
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
            {
                user_id: userId,
                template_id: sendTemplateId,
                channel: sendChannel,
                data: parsed.value,
            },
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

    return (
        <DashboardLayout>
            <Head title="Sends" />
            <PageHeader
                title="Sends"
                description="Send ledger, message API and templates."
            >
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
                            <Label htmlFor="sends-user">user_id</Label>
                            <Input id="sends-user" name="user_id" defaultValue={filters?.user_id ?? ''} placeholder="usr_…" className="w-60 font-mono text-xs" />
                        </div>
                        <div className="space-y-1.5">
                            <Label htmlFor="sends-status">status</Label>
                            <Select id="sends-status" name="status" defaultValue={filters?.status ?? ''}
                                items={{ "": 'All statuses' }}>
                                <SelectTrigger className="w-44">
                                    <SelectValue />
                                </SelectTrigger>
                                <SelectContent>
                                    <SelectItem value="">All statuses</SelectItem>
                                    {LEDGER_STATUSES.map((status) => (
                                        <SelectItem key={status} value={status}>{status}</SelectItem>
                                    ))}
                                </SelectContent>
                            </Select>
                        </div>
                        <div className="space-y-1.5">
                            <Label htmlFor="sends-channel">channel</Label>
                            <Select id="sends-channel" name="channel" defaultValue={filters?.channel ?? ''}
                                items={{
                                    "": "All channels",
                                    "email": "email",
                                    "sms": "sms",
                                }}>
                                <SelectTrigger className="w-40">
                                    <SelectValue />
                                </SelectTrigger>
                                <SelectContent>
                                    <SelectItem value="">All channels</SelectItem>
                                    <SelectItem value="email">email</SelectItem>
                                    <SelectItem value="sms">sms</SelectItem>
                                </SelectContent>
                            </Select>
                        </div>
                        <div className="space-y-1">
                            <Label htmlFor="sends-journey">journey_id</Label>
                            <Input id="sends-journey" name="journey_id" defaultValue={filters?.journey_id ?? ''} className="w-56 font-mono text-xs" />
                        </div>
                        <div className="space-y-1">
                            <Label htmlFor="sends-run">run_id</Label>
                            <Input id="sends-run" name="run_id" defaultValue={filters?.run_id ?? ''} className="w-56 font-mono text-xs" />
                        </div>
                        <Button type="submit" variant="outline" size="sm">Filter</Button>
                    </form>

                    {sends.data.length === 0 ? (
                        <EmptyState title="No sends" message="No messages match this filter." />
                    ) : (
                        <>
                            <Table>
                                <caption className="sr-only">Send log</caption>
                                <TableHeader>
                                    <TableRow>
                                        <TableHead scope="col">Created</TableHead>
                                        <TableHead scope="col">Channel</TableHead>
                                        <TableHead scope="col">Origin</TableHead>
                                        <TableHead scope="col">Status</TableHead>
                                        <TableHead scope="col">Provider</TableHead>
                                        <TableHead scope="col">Attempts</TableHead>
                                        <TableHead scope="col"><span className="sr-only">Details</span></TableHead>
                                    </TableRow>
                                </TableHeader>
                                <TableBody>
                                    {sends.data.map((send) => {
                                        const open = expanded.has(send.message_id);
                                        return (
                                            <React.Fragment key={send.message_id}>
                                                <TableRow>
                                                    <TableCell><Ts value={send.created_at} /></TableCell>
                                                    <TableCell>{send.channel}</TableCell>
                                                    <TableCell>{send.origin ?? '—'}</TableCell>
                                                    <TableCell>
                                                        <StatusBadge value={send.status} />
                                                        {send.status_reason ? (
                                                            <span className="ml-2 font-mono text-xs text-muted-foreground">{send.status_reason}</span>
                                                        ) : null}
                                                    </TableCell>
                                                    <TableCell>{send.provider ?? '—'}</TableCell>
                                                    <TableCell>{send.attempts ?? 0}</TableCell>
                                                    <TableCell>
                                                        <Button type="button" variant="ghost" size="sm" onClick={() => toggle(send.message_id)} aria-expanded={open}>
                                                            {open ? 'Hide' : 'Details'}
                                                        </Button>
                                                    </TableCell>
                                                </TableRow>
                                                {open ? (
                                                    <TableRow>
                                                        <TableCell colSpan={7}>
                                                            <dl className="grid grid-cols-1 gap-x-6 gap-y-1 text-xs sm:grid-cols-2 lg:grid-cols-3">
                                                                <div>message_id: <span title={send.message_id} className="font-mono">{send.message_id}</span></div>
                                                                <div>idempotency_key: <span className="font-mono">{send.idempotency_key ?? '—'}</span></div>
                                                                <div>provider_message_id: <span className="font-mono">{send.provider_message_id ?? '—'}</span></div>
                                                                <div>
                                                                    recipient_hash:{' '}
                                                                    <span title={send.recipient_hash ?? undefined} className="font-mono">
                                                                        {truncHash(send.recipient_hash)}
                                                                    </span>{' '}
                                                                    (hash only)
                                                                </div>
                                                                <div>
                                                                    user_id:{' '}
                                                                    {send.user_id ? (
                                                                        <Link href={`/profiles/${send.user_id}`} className="font-mono underline-offset-4 hover:underline">{send.user_id}</Link>
                                                                    ) : '—'}
                                                                </div>
                                                                <div>journey_id: <ShortId value={send.journey_id} /></div>
                                                                <div>run_id: <ShortId value={send.run_id} /></div>
                                                                <div>scheduled_at: <Ts value={send.scheduled_at} />{send.scheduled_at ? ' (held until)' : ''}</div>
                                                                <div>sent_at: <Ts value={send.sent_at} /></div>
                                                                <div>accepted_at: <Ts value={send.accepted_at} /></div>
                                                                <div>delivered_at: <Ts value={send.delivered_at} /></div>
                                                                <div>bounced_at: <Ts value={send.bounced_at} /></div>
                                                                <div>failed_at: <Ts value={send.failed_at} /></div>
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
                                            ? 'Create an email or SMS template to preview it and use it from journeys or the send API.'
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
                                            <TableHead scope="col"><span className="sr-only">Actions</span></TableHead>
                                        </TableRow>
                                    </TableHeader>
                                    <TableBody>
                                        {templates.map((template) => (
                                            <TableRow key={template.template_id}>
                                                <TableCell className="font-medium">{template.name}</TableCell>
                                                <TableCell>{template.channel}</TableCell>
                                                <TableCell><StatusBadge value={template.status} /></TableCell>
                                                <TableCell>{template.version}</TableCell>
                                                <TableCell className="max-w-xs truncate text-xs text-muted-foreground">{template.subject ?? '—'}</TableCell>
                                                <TableCell><Ts value={template.created_at} /></TableCell>
                                                <TableCell>
                                                    <Button type="button" size="sm" variant="outline" onClick={() => openPreview(template.template_id)}>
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
                            Sends a template message to one profile via the send API (policy gate and suppression checks apply).
                        </DialogDescription>
                    </DialogHeader>
                    <form onSubmit={submitSend} className="space-y-4">
                        <Field label="user_id" htmlFor="send-user" error={fieldMessage(sendError, 'user_id')}>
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
                            <Select id="send-template" value={sendTemplateId} onValueChange={(value) => {
                                    const id = value;
                                    setSendTemplateId(id ?? '');
                                    const found = templates?.find((t) => t.template_id === id);
                                    if (found) {
                                        setSendChannel(found.channel === 'sms' ? 'sms' : 'email');
                                    }
                                }} required
                                items={{
                                    "": 'Select a template…',
                                    ...Object.fromEntries(
                                        (templates ?? []).map((template) => [
                                            template.template_id,
                                            `${template.name} (${template.channel}${template.subject ? ` — ${template.subject}` : ''})`,
                                        ]),
                                    ),
                                }}>
                                <SelectTrigger className="w-full">
                                    <SelectValue />
                                </SelectTrigger>
                                <SelectContent>
                                    <SelectItem value="">Select a template…</SelectItem>
                                    {(templates ?? []).map((template) => (
                                        <SelectItem key={template.template_id} value={template.template_id}>
                                            {template.name} ({template.channel}{template.subject ? ` — ${template.subject}` : ''})
                                        </SelectItem>
                                    ))}
                                </SelectContent>
                            </Select>
                        </Field>
                        {selectedSendTemplate ? (
                            <p className="text-xs text-muted-foreground">
                                Channel: <code className="font-mono">{selectedSendTemplate.channel}</code> · template_id:{' '}
                                <code className="font-mono">{selectedSendTemplate.template_id}</code>
                            </p>
                        ) : null}
                        <Field
                            label="Channel"
                            htmlFor="send-channel"
                            error={fieldMessage(sendError, 'channel')}
                            hint={selectedSendTemplate ? 'Must match the template channel.' : undefined}
                        >
                            <Select id="send-channel" value={sendChannel} onValueChange={(value) => setSendChannel(value === 'sms' ? 'sms' : 'email')}>
                                <SelectTrigger className="w-full">
                                    <SelectValue />
                                </SelectTrigger>
                                <SelectContent>
                                    <SelectItem value="email">email</SelectItem>
                                    <SelectItem value="sms">sms</SelectItem>
                                </SelectContent>
                            </Select>
                        </Field>
                        <Field label="Template data (JSON object)" htmlFor="send-data" error={sendDataError ?? fieldMessage(sendError, 'data')}>
                            <JsonEditor id="send-data" value={sendDataText} onChange={setSendDataText} rows={5} />
                        </Field>
                        <Field label="Idempotency-Key (optional)" htmlFor="send-idem" hint="Leave empty to let the server generate one. Same key + same body replays the accepted message." error={fieldMessage(sendError, 'Idempotency-Key')}>
                            <Input id="send-idem" value={sendIdemKey} onChange={(event) => setSendIdemKey(event.target.value)} className="font-mono text-xs" />
                        </Field>
                        <ProblemAlert error={sendError} />
                        <DialogFooter>
                            <Button type="button" variant="outline" onClick={() => setSendOpen(false)} disabled={sendBusy}>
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
                            <JsonEditor id="preview-data" value={previewDataText} onChange={setPreviewDataText} rows={6} />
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
                                    <pre className="mt-0.5 max-h-60 overflow-auto whitespace-pre-wrap break-words font-sans text-sm">{previewResult.body}</pre>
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
                            <Button type="button" variant="outline" onClick={() => setPreviewOpen(false)} disabled={previewBusy}>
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
