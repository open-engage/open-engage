import * as React from 'react';

import { Head, Link, router } from '@inertiajs/react';
import { DownloadSimpleIcon, EyeIcon, EyeSlashIcon, GitMergeIcon, ShieldSlashIcon } from '@phosphor-icons/react';
import { toast } from '../../lib/toast';

import DashboardLayout from '../../layouts/DashboardLayout';
import { apiDelete, apiGet, apiPost } from '../../lib/api';
import type { ApiErrorInfo } from '../../lib/api';
import { usePermissions } from '../../lib/session';
import type { Consent, ErrorInfo, JsonObject, PageList, Profile, ProfileEvent, SendRecord, SessionInfo } from '../../lib/types';
import { Alert, AlertDescription, AlertTitle } from '../../components/ui/alert';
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
import { NativeSelect, NativeSelectOption } from '../../components/ui/native-select';
import { Checkbox } from '../../components/ui/checkbox';
import { Field as FieldRoot, FieldLabel } from '../../components/ui/field';
import { Label } from '../../components/ui/label';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '../../components/ui/tabs';
import { ConfirmDialog } from '../../components/confirm-dialog';
import { Field, JsonEditor, ProblemAlert, fieldMessage, parseJsonText } from '../../components/forms';
import {
    CopyButton,
    DefinitionList,
    EmptyState,
    ErrorState,
    JsonView,
    NextPage,
    PageHeader,
    ShortId,
    StatusBadge,
    Ts,
    asObject,
} from '../../components/shared';

interface Props {
    profile: Profile | null;
    erased?: boolean;
    user_id?: string;
    events?: PageList<ProfileEvent>;
    consents?: PageList<Consent> & { history?: boolean };
    sends?: PageList<SendRecord>;
    include_pii?: boolean;
    error?: ErrorInfo;
    session?: SessionInfo;
}

interface MergePreview {
    dry_run: boolean;
    merge_id?: string | null;
    source_user_id: string;
    target_user_id: string;
    moved?: JsonObject;
    conflicts?: string[];
    [key: string]: unknown;
}

interface ExportInfo {
    export_id: string;
    status: string;
    download_url?: string | null;
    error?: string | null;
    row_count?: number | null;
    format?: string;
    [key: string]: unknown;
}

const USER_ID_RE = /^usr_[0-9a-f]{32}$/;
const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

function sleep(ms: number): Promise<void> {
    return new Promise((resolve) => window.setTimeout(resolve, ms));
}

export default function ProfileDetail(props: Props) {
    const { profile, erased, error } = props;
    const { csrf, canManage, canErase, canUnmask } = usePermissions();
    const userId = profile?.user_id ?? props.user_id ?? '';
    const unmasked = Boolean(profile?.pii_unmasked);

    const [mergeOpen, setMergeOpen] = React.useState(false);
    const [mergeTarget, setMergeTarget] = React.useState('');
    const [mergeReason, setMergeReason] = React.useState('');
    const [mergePreview, setMergePreview] = React.useState<MergePreview | null>(null);
    const [mergeError, setMergeError] = React.useState<ApiErrorInfo | null>(null);
    const [mergeBusy, setMergeBusy] = React.useState(false);

    const [unmergeOpen, setUnmergeOpen] = React.useState(false);
    const [unmergeId, setUnmergeId] = React.useState('');
    const [unmergeReason, setUnmergeReason] = React.useState('');
    const [unmergeError, setUnmergeError] = React.useState<ApiErrorInfo | null>(null);
    const [unmergeBusy, setUnmergeBusy] = React.useState(false);

    const [suppressOpen, setSuppressOpen] = React.useState(false);
    const [suppressChannel, setSuppressChannel] = React.useState('all');
    const [suppressReason, setSuppressReason] = React.useState('manual');
    const [suppressExpires, setSuppressExpires] = React.useState('');
    const [suppressCancelRuns, setSuppressCancelRuns] = React.useState(true);
    const [suppressError, setSuppressError] = React.useState<ApiErrorInfo | null>(null);
    const [suppressBusy, setSuppressBusy] = React.useState(false);

    const [consentOpen, setConsentOpen] = React.useState(false);
    const [consentChannel, setConsentChannel] = React.useState('email');
    const [consentPurpose, setConsentPurpose] = React.useState('marketing');
    const [consentStatus, setConsentStatus] = React.useState('granted');
    const [consentSource, setConsentSource] = React.useState('api');
    const [consentError, setConsentError] = React.useState<ApiErrorInfo | null>(null);
    const [consentBusy, setConsentBusy] = React.useState(false);

    const [eraseOpen, setEraseOpen] = React.useState(false);
    const [eraseError, setEraseError] = React.useState<ApiErrorInfo | null>(null);
    const [eraseBusy, setEraseBusy] = React.useState(false);

    const [dsarOpen, setDsarOpen] = React.useState(false);
    const [dsarFormat, setDsarFormat] = React.useState<'json' | 'csv'>('json');
    const [dsarExport, setDsarExport] = React.useState<ExportInfo | null>(null);
    const [dsarError, setDsarError] = React.useState<ApiErrorInfo | null>(null);
    const [dsarBusy, setDsarBusy] = React.useState(false);

    const toggleUnmask = () => {
        if (unmasked) {
            router.visit(`/profiles/${userId}`);
        } else {
            router.get(`/profiles/${userId}`, { include_pii: 'true' });
        }
    };

    const runMerge = async (dryRun: boolean) => {
        setMergeError(null);
        const target = mergeTarget.trim();
        if (!USER_ID_RE.test(target)) {
            setMergeError({ detail: 'target user_id must look like usr_ followed by 32 lowercase hex characters.', code: 'invalid_payload' });
            return;
        }
        setMergeBusy(true);
        const body: Record<string, unknown> = {
            source_user_id: userId,
            target_user_id: target,
            dry_run: dryRun,
        };
        if (mergeReason.trim()) {
            body.reason = mergeReason.trim();
        }
        const result = await apiPost<MergePreview>('/v1/profiles/merge', body, { csrf, quiet: true });
        setMergeBusy(false);
        if (!result.ok || !result.data) {
            setMergeError(result.error);
            setMergePreview(null);
            return;
        }
        if (dryRun) {
            setMergePreview(result.data);
            toast.success('Dry run ready — review the moved counts before merging.');
        } else {
            toast.success('Profiles merged.');
            setMergeOpen(false);
            setMergePreview(null);
            setMergeTarget('');
            router.visit(`/profiles/${target}`);
        }
    };

    const runUnmerge = async (event: React.FormEvent) => {
        event.preventDefault();
        setUnmergeError(null);
        const id = unmergeId.trim();
        if (!UUID_RE.test(id)) {
            setUnmergeError({ detail: 'merge_id must be a uuid (from a merge response or the audit log).', code: 'invalid_payload' });
            return;
        }
        setUnmergeBusy(true);
        const body: Record<string, unknown> = {};
        if (unmergeReason.trim()) {
            body.reason = unmergeReason.trim();
        }
        const result = await apiPost<JsonObject>(`/v1/profiles/merges/${id}/unmerge`, body, { csrf, quiet: true });
        setUnmergeBusy(false);
        if (result.ok) {
            toast.success('Merge reverted.');
            setUnmergeOpen(false);
            setUnmergeId('');
            setUnmergeReason('');
            router.reload();
        } else {
            setUnmergeError(result.error);
        }
    };

    const runSuppress = async (event: React.FormEvent) => {
        event.preventDefault();
        setSuppressError(null);
        const body: Record<string, unknown> = {
            channel: suppressChannel === 'all' ? undefined : suppressChannel,
            reason: suppressReason,
            cancel_open_runs: suppressCancelRuns,
        };
        if (suppressExpires.trim()) {
            const parsed = new Date(suppressExpires);
            if (Number.isNaN(parsed.getTime())) {
                setSuppressError({ detail: 'expires_at must be a valid date/time.', code: 'invalid_payload' });
                return;
            }
            body.expires_at = parsed.toISOString();
        }
        setSuppressBusy(true);
        const result = await apiPost<JsonObject>(`/v1/profiles/${userId}/suppress`, body, { csrf, quiet: true });
        setSuppressBusy(false);
        if (result.ok) {
            toast.success('Profile suppressed.');
            setSuppressOpen(false);
            router.reload();
        } else {
            setSuppressError(result.error);
        }
    };

    const runConsent = async (event: React.FormEvent) => {
        event.preventDefault();
        setConsentError(null);
        setConsentBusy(true);
        const result = await apiPost<Consent>(
            `/v1/profiles/${userId}/consents`,
            {
                channel: consentChannel,
                purpose: consentPurpose.trim(),
                status: consentStatus,
                source: consentSource,
            },
            { csrf, quiet: true },
        );
        setConsentBusy(false);
        if (result.ok) {
            toast.success('Consent recorded.');
            setConsentOpen(false);
            router.reload();
        } else {
            setConsentError(result.error);
        }
    };

    const runErase = async () => {
        setEraseBusy(true);
        setEraseError(null);
        const result = await apiDelete(`/v1/profiles/${userId}`, { csrf, quiet: true });
        setEraseBusy(false);
        if (result.ok) {
            toast.success('Erasure requested. The saga runs in the background.');
            setEraseOpen(false);
            router.visit('/privacy');
        } else {
            setEraseError(result.error);
        }
    };

    const runDsar = async (event: React.FormEvent) => {
        event.preventDefault();
        setDsarError(null);
        setDsarBusy(true);
        setDsarExport(null);
        const created = await apiPost<ExportInfo>(
            `/v1/profiles/${userId}/export`,
            { format: dsarFormat },
            { csrf, quiet: true },
        );
        if (!created.ok || !created.data) {
            setDsarBusy(false);
            setDsarError(created.error);
            return;
        }
        const exportId = created.data.export_id;
        let job: ExportInfo = created.data;
        for (let attempt = 0; attempt < 40 && job.status !== 'completed' && job.status !== 'failed'; attempt += 1) {
            await sleep(600);
            const polled = await apiGet<ExportInfo>(`/v1/profiles/${userId}/export/${exportId}`, { quiet: true });
            if (polled.ok && polled.data) {
                job = polled.data;
            }
        }
        setDsarBusy(false);
        setDsarExport(job);
        if (job.status === 'completed') {
            toast.success('Export ready.');
        } else if (job.status === 'failed') {
            setDsarError({ detail: job.error ?? 'Export generation failed.', code: 'export_failed' });
        } else {
            setDsarError({ detail: 'Export is still being generated. Re-open to check again shortly.', code: 'export_not_ready' });
        }
    };

    return (
        <DashboardLayout>
            <Head title={userId ? `Profile ${userId}` : 'Profile'} />

            {error ? (
                <>
                    <PageHeader title="Profile" />
                    <ErrorState error={error} />
                </>
            ) : erased ? (
                <>
                    <PageHeader title="Profile" description={userId} />
                    <Alert variant="destructive">
                        <AlertTitle>Profile erased</AlertTitle>
                        <AlertDescription>
                            <p>
                                This profile has been erased. No identifiers, attributes, or events are available
                                for <code className="font-mono text-xs">{userId}</code>.
                            </p>
                        </AlertDescription>
                    </Alert>
                </>
            ) : profile ? (
                <>
                    <PageHeader title={profile.user_id} description="Profile detail and timeline.">
                        <div className="flex flex-wrap items-center gap-2">
                            <StatusBadge value={profile.status} />
                            {profile.suppressed ? <Badge variant="destructive">suppressed</Badge> : null}
                            <CopyButton value={profile.user_id} label="Copy id" />
                            {canUnmask ? (
                                <Button type="button" variant="outline" size="sm" onClick={toggleUnmask}>
                                    {unmasked ? (
                                        <>
                                            <EyeSlashIcon data-icon="inline-start" aria-hidden="true" /> Hide PII
                                        </>
                                    ) : (
                                        <>
                                            <EyeIcon data-icon="inline-start" aria-hidden="true" /> Unmask
                                        </>
                                    )}
                                </Button>
                            ) : null}
                            {canManage ? (
                                <>
                                    <Button
                                        type="button"
                                        variant="outline"
                                        size="sm"
                                        onClick={() => {
                                            setMergeTarget('');
                                            setMergeReason('');
                                            setMergePreview(null);
                                            setMergeError(null);
                                            setMergeOpen(true);
                                        }}
                                    >
                                        <GitMergeIcon data-icon="inline-start" aria-hidden="true" /> Merge
                                    </Button>
                                    <Button
                                        type="button"
                                        variant="outline"
                                        size="sm"
                                        onClick={() => {
                                            setUnmergeId('');
                                            setUnmergeReason('');
                                            setUnmergeError(null);
                                            setUnmergeOpen(true);
                                        }}
                                    >
                                        Unmerge
                                    </Button>
                                    <Button
                                        type="button"
                                        variant="outline"
                                        size="sm"
                                        onClick={() => {
                                            setSuppressError(null);
                                            setSuppressOpen(true);
                                        }}
                                    >
                                        <ShieldSlashIcon data-icon="inline-start" aria-hidden="true" /> Suppress
                                    </Button>
                                    <Button
                                        type="button"
                                        variant="outline"
                                        size="sm"
                                        onClick={() => {
                                            setDsarExport(null);
                                            setDsarError(null);
                                            setDsarOpen(true);
                                        }}
                                    >
                                        <DownloadSimpleIcon data-icon="inline-start" aria-hidden="true" /> Export data
                                    </Button>
                                </>
                            ) : null}
                            {canErase ? (
                                <Button
                                    type="button"
                                    variant="outline"
                                    size="sm"
                                    className="text-destructive"
                                    onClick={() => {
                                        setEraseError(null);
                                        setEraseOpen(true);
                                    }}
                                >
                                    Erase
                                </Button>
                            ) : null}
                        </div>
                    </PageHeader>

                    {unmasked ? (
                        <Alert className="mb-6">
                            <AlertTitle>Unmasked PII visible</AlertTitle>
                            <AlertDescription>
                                This access was audit-logged. Unmasked values are cleared when you navigate away.
                            </AlertDescription>
                        </Alert>
                    ) : null}

                    {profile.suppressed && (profile.suppression_reasons?.length ?? 0) > 0 ? (
                        <Alert variant="destructive" className="mb-6">
                            <AlertTitle>Suppressed</AlertTitle>
                            <AlertDescription>
                                Reasons: {profile.suppression_reasons?.join(', ')}
                            </AlertDescription>
                        </Alert>
                    ) : null}

                    <div className="grid gap-6 lg:grid-cols-2">
                        <Card>
                            <CardHeader>
                                <CardTitle>Identifiers</CardTitle>
                                <CardDescription>
                                    Email and phone are masked unless unmasked above.
                                </CardDescription>
                            </CardHeader>
                            <CardContent>
                                {profile.identifiers.length === 0 ? (
                                    <p className="text-sm text-muted-foreground">No identifiers.</p>
                                ) : (
                                    <Table>
                                        <TableHeader>
                                            <TableRow>
                                                <TableHead scope="col">Type</TableHead>
                                                <TableHead scope="col">Value</TableHead>
                                                <TableHead scope="col">Created</TableHead>
                                            </TableRow>
                                        </TableHeader>
                                        <TableBody>
                                            {profile.identifiers.map((identifier, index) => (
                                                <TableRow key={`${identifier.type}-${index}`}>
                                                    <TableCell className="font-mono text-xs">{identifier.type}</TableCell>
                                                    <TableCell className="font-mono text-xs">{identifier.value}</TableCell>
                                                    <TableCell>
                                                        <Ts value={identifier.created_at} />
                                                    </TableCell>
                                                </TableRow>
                                            ))}
                                        </TableBody>
                                    </Table>
                                )}
                                <div className="mt-4">
                                    <DefinitionList
                                        items={[
                                            ['status', profile.status],
                                            ['anonymous_id', profile.anonymous_id ?? '—'],
                                            ['event_count', String(profile.event_count ?? 0)],
                                            ['first_seen_at', <Ts key="f" value={profile.first_seen_at} />],
                                            ['last_seen_at', <Ts key="l" value={profile.last_seen_at} />],
                                            ['created_at', <Ts key="c" value={profile.created_at} />],
                                            [
                                                'merged_into',
                                                profile.merged_into ? (
                                                    <ShortId value={profile.merged_into} href={`/profiles/${profile.merged_into}`} />
                                                ) : (
                                                    '—'
                                                ),
                                            ],
                                        ]}
                                    />
                                </div>
                            </CardContent>
                        </Card>

                        <Card>
                            <CardHeader>
                                <CardTitle>Attributes</CardTitle>
                            </CardHeader>
                            <CardContent>
                                {Object.keys(asObject(profile.attributes)).length === 0 ? (
                                    <p className="text-sm text-muted-foreground">No attributes.</p>
                                ) : (
                                    <DefinitionList
                                        items={Object.entries(asObject(profile.attributes)).map(([key, value]) => [
                                            key,
                                            typeof value === 'object' ? JSON.stringify(value) : String(value),
                                        ])}
                                    />
                                )}
                                <div className="mt-4">
                                    <JsonView value={profile.attributes} label="Raw attributes JSON" />
                                </div>
                            </CardContent>
                        </Card>
                    </div>

                    <Card className="mt-6">
                        <CardContent className="pt-6">
                            <Tabs defaultValue="events">
                                <TabsList aria-label="Profile sections">
                                    <TabsTrigger value="events">Events</TabsTrigger>
                                    <TabsTrigger value="consents">Consents</TabsTrigger>
                                    <TabsTrigger value="sends">Sends</TabsTrigger>
                                </TabsList>

                                <TabsContent value="events">
                                    <form method="get" action={`/profiles/${userId}`} className="mb-4 flex flex-wrap items-end gap-3">
                                        <div className="space-y-1">
                                            <Label htmlFor="events-type">type</Label>
                                            <Input id="events-type" name="type" placeholder="event type" className="w-44" />
                                        </div>
                                        <div className="space-y-1">
                                            <Label htmlFor="events-from">from</Label>
                                            <Input id="events-from" name="from" placeholder="RFC 3339" className="w-52" />
                                        </div>
                                        <div className="space-y-1">
                                            <Label htmlFor="events-to">to</Label>
                                            <Input id="events-to" name="to" placeholder="RFC 3339" className="w-52" />
                                        </div>
                                        <Button type="submit" variant="outline" size="sm">Filter</Button>
                                    </form>
                                    {props.events && props.events.data.length > 0 ? (
                                        <>
                                            <Table>
                                                <TableHeader>
                                                    <TableRow>
                                                        <TableHead scope="col">Type</TableHead>
                                                        <TableHead scope="col">Occurred</TableHead>
                                                        <TableHead scope="col">Received</TableHead>
                                                        <TableHead scope="col">Event</TableHead>
                                                        <TableHead scope="col">Properties</TableHead>
                                                    </TableRow>
                                                </TableHeader>
                                                <TableBody>
                                                    {props.events.data.map((event) => (
                                                        <TableRow key={event.event_id}>
                                                            <TableCell className="font-mono text-xs">{event.type}</TableCell>
                                                            <TableCell><Ts value={event.occurred_at} /></TableCell>
                                                            <TableCell><Ts value={event.received_at} /></TableCell>
                                                            <TableCell><ShortId value={event.event_id} /></TableCell>
                                                            <TableCell><JsonView value={event.properties} label="JSON" /></TableCell>
                                                        </TableRow>
                                                    ))}
                                                </TableBody>
                                            </Table>
                                            <NextPage nextCursor={props.events.next_cursor} />
                                        </>
                                    ) : (
                                        <EmptyState title="No events" message="No events match this profile and filter." />
                                    )}
                                </TabsContent>

                                <TabsContent value="consents">
                                    <div className="mb-4 flex flex-wrap items-center gap-3 text-sm">
                                        <span className="text-muted-foreground">
                                            {props.consents?.history ? 'Full history' : 'Latest per channel/purpose'}
                                        </span>
                                        <Link
                                            href={`/profiles/${userId}?history=${props.consents?.history ? 'false' : 'true'}`}
                                            className="text-primary underline-offset-4 hover:underline"
                                        >
                                            {props.consents?.history ? 'Show latest only' : 'Show history'}
                                        </Link>
                                        {canManage ? (
                                            <Button
                                                type="button"
                                                size="sm"
                                                onClick={() => {
                                                    setConsentPurpose('marketing');
                                                    setConsentStatus('granted');
                                                    setConsentChannel('email');
                                                    setConsentSource('api');
                                                    setConsentError(null);
                                                    setConsentOpen(true);
                                                }}
                                            >
                                                Record consent
                                            </Button>
                                        ) : null}
                                    </div>
                                    {props.consents && props.consents.data.length > 0 ? (
                                        <>
                                            <Table>
                                                <TableHeader>
                                                    <TableRow>
                                                        <TableHead scope="col">Channel</TableHead>
                                                        <TableHead scope="col">Purpose</TableHead>
                                                        <TableHead scope="col">Status</TableHead>
                                                        <TableHead scope="col">Source</TableHead>
                                                        <TableHead scope="col">Recorded</TableHead>
                                                    </TableRow>
                                                </TableHeader>
                                                <TableBody>
                                                    {props.consents.data.map((consent) => (
                                                        <TableRow key={consent.consent_id}>
                                                            <TableCell>{consent.channel}</TableCell>
                                                            <TableCell>{consent.purpose}</TableCell>
                                                            <TableCell><StatusBadge value={consent.status} /></TableCell>
                                                            <TableCell>{consent.source ?? '—'}</TableCell>
                                                            <TableCell><Ts value={consent.recorded_at} /></TableCell>
                                                        </TableRow>
                                                    ))}
                                                </TableBody>
                                            </Table>
                                            <NextPage nextCursor={props.consents.next_cursor} />
                                        </>
                                    ) : (
                                        <EmptyState title="No consents" message="No consent records for this profile." />
                                    )}
                                </TabsContent>

                                <TabsContent value="sends">
                                    {props.sends && props.sends.data.length > 0 ? (
                                        <Table>
                                            <TableHeader>
                                                <TableRow>
                                                    <TableHead scope="col">Created</TableHead>
                                                    <TableHead scope="col">Channel</TableHead>
                                                    <TableHead scope="col">Status</TableHead>
                                                    <TableHead scope="col">Provider</TableHead>
                                                    <TableHead scope="col">Attempts</TableHead>
                                                </TableRow>
                                            </TableHeader>
                                            <TableBody>
                                                {props.sends.data.map((send) => (
                                                    <TableRow key={send.message_id}>
                                                        <TableCell><Ts value={send.created_at} /></TableCell>
                                                        <TableCell>{send.channel}</TableCell>
                                                        <TableCell>
                                                            <StatusBadge value={send.status} />
                                                            {send.status_reason ? (
                                                                <span className="ml-2 font-mono text-xs text-muted-foreground">{send.status_reason}</span>
                                                            ) : null}
                                                        </TableCell>
                                                        <TableCell>{send.provider ?? '—'}</TableCell>
                                                        <TableCell>{send.attempts ?? 0}</TableCell>
                                                    </TableRow>
                                                ))}
                                            </TableBody>
                                        </Table>
                                    ) : (
                                        <EmptyState title="No sends" message="No messages have been sent to this profile." />
                                    )}
                                </TabsContent>
                            </Tabs>
                        </CardContent>
                    </Card>
                </>
            ) : null}

            <Dialog open={mergeOpen} onOpenChange={setMergeOpen}>
                <DialogContent className="sm:max-w-xl">
                    <DialogHeader>
                        <DialogTitle>Merge profile</DialogTitle>
                        <DialogDescription>
                            Merges <code className="font-mono text-xs">{userId}</code> (source) into another profile (target). Run a dry run first to see what moves and which identifier conflicts exist.
                        </DialogDescription>
                    </DialogHeader>
                    <form
                        onSubmit={(event) => {
                            event.preventDefault();
                            void runMerge(false);
                        }}
                        className="space-y-4"
                    >
                        <Field label="Target user_id" htmlFor="merge-target" error={fieldMessage(mergeError, 'target_user_id')}>
                            <Input
                                id="merge-target"
                                value={mergeTarget}
                                onChange={(event) => {
                                    setMergeTarget(event.target.value);
                                    setMergePreview(null);
                                }}
                                placeholder="usr_…"
                                className="font-mono text-xs"
                                required
                            />
                        </Field>
                        <Field label="Reason (optional)" htmlFor="merge-reason" error={fieldMessage(mergeError, 'reason')}>
                            <Input id="merge-reason" value={mergeReason} onChange={(event) => setMergeReason(event.target.value)} maxLength={500} />
                        </Field>
                        {mergePreview ? (
                            <div className="rounded-md border bg-muted/40 p-3 text-sm">
                                <p className="font-medium">Dry run: what would move</p>
                                <DefinitionList
                                    items={Object.entries(asObject(mergePreview.moved)).map(([key, value]) => [key, String(value)])}
                                />
                                {(mergePreview.conflicts?.length ?? 0) > 0 ? (
                                    <p className="mt-2 text-xs text-destructive">Conflicts: {mergePreview.conflicts?.join(', ')}</p>
                                ) : (
                                    <p className="mt-2 text-xs text-muted-foreground">No type conflicts.</p>
                                )}
                            </div>
                        ) : null}
                        <ProblemAlert error={mergeError} />
                        <DialogFooter className="justify-between gap-2 sm:justify-between">
                            <Button type="button" variant="outline" disabled={mergeBusy || !mergeTarget.trim()} onClick={() => void runMerge(true)}>
                                {mergeBusy ? 'Working…' : 'Dry run'}
                            </Button>
                            <div className="flex gap-2">
                                <Button type="button" variant="outline" onClick={() => setMergeOpen(false)} disabled={mergeBusy}>
                                    Cancel
                                </Button>
                                <Button type="submit" disabled={mergeBusy || !mergeTarget.trim() || !mergePreview}>
                                    {mergeBusy ? 'Merging…' : 'Merge into target'}
                                </Button>
                            </div>
                        </DialogFooter>
                    </form>
                </DialogContent>
            </Dialog>

            <Dialog open={unmergeOpen} onOpenChange={setUnmergeOpen}>
                <DialogContent>
                    <DialogHeader>
                        <DialogTitle>Unmerge a merge</DialogTitle>
                        <DialogDescription>
                            Restores the source profile from its snapshot and moves back the merged identifiers. Only the latest merge of a pair can be reverted within 30 days.
                        </DialogDescription>
                    </DialogHeader>
                    <form onSubmit={runUnmerge} className="space-y-4">
                        <Field label="merge_id" htmlFor="unmerge-id" hint="Found in the merge response or the audit log (profile.merged)." error={fieldMessage(unmergeError, 'merge_id')}>
                            <Input
                                id="unmerge-id"
                                value={unmergeId}
                                onChange={(event) => setUnmergeId(event.target.value)}
                                placeholder="00000000-0000-0000-0000-000000000000"
                                className="font-mono text-xs"
                                required
                            />
                        </Field>
                        <Field label="Reason (optional)" htmlFor="unmerge-reason" error={fieldMessage(unmergeError, 'reason')}>
                            <Input id="unmerge-reason" value={unmergeReason} onChange={(event) => setUnmergeReason(event.target.value)} maxLength={500} />
                        </Field>
                        <ProblemAlert error={unmergeError} />
                        <DialogFooter>
                            <Button type="button" variant="outline" onClick={() => setUnmergeOpen(false)} disabled={unmergeBusy}>
                                Cancel
                            </Button>
                            <Button type="submit" disabled={unmergeBusy || !unmergeId.trim()}>
                                {unmergeBusy ? 'Reverting…' : 'Unmerge'}
                            </Button>
                        </DialogFooter>
                    </form>
                </DialogContent>
            </Dialog>

            <Dialog open={suppressOpen} onOpenChange={setSuppressOpen}>
                <DialogContent>
                    <DialogHeader>
                        <DialogTitle>Suppress profile</DialogTitle>
                        <DialogDescription>
                            Blocks future sends on the selected channel(s) for this profile&apos;s email/phone hashes.
                        </DialogDescription>
                    </DialogHeader>
                    <form onSubmit={runSuppress} className="space-y-4">
                        <Field label="Channel" htmlFor="suppress-channel" error={fieldMessage(suppressError, 'channel')}>
                            <NativeSelect
                                id="suppress-channel"
                                value={suppressChannel}
                                onChange={(event) => setSuppressChannel(event.target.value)}
                                className="w-full"
                            >
                                <NativeSelectOption value="all">all channels</NativeSelectOption>
                                <NativeSelectOption value="email">email</NativeSelectOption>
                                <NativeSelectOption value="sms">sms</NativeSelectOption>
                                <NativeSelectOption value="webhook">webhook</NativeSelectOption>
                            </NativeSelect>
                        </Field>
                        <Field label="Reason" htmlFor="suppress-reason" error={fieldMessage(suppressError, 'reason')}>
                            <NativeSelect
                                id="suppress-reason"
                                value={suppressReason}
                                onChange={(event) => setSuppressReason(event.target.value)}
                                className="w-full"
                            >
                                <NativeSelectOption value="manual">manual</NativeSelectOption>
                                <NativeSelectOption value="bounce">bounce</NativeSelectOption>
                                <NativeSelectOption value="complaint">complaint</NativeSelectOption>
                                <NativeSelectOption value="unsubscribe">unsubscribe</NativeSelectOption>
                                <NativeSelectOption value="invalid">invalid</NativeSelectOption>
                            </NativeSelect>
                        </Field>
                        <Field label="Expires at (optional)" htmlFor="suppress-expires" hint="Empty = indefinite. Local time converted to ISO 8601." error={fieldMessage(suppressError, 'expires_at')}>
                            <Input id="suppress-expires" type="datetime-local" value={suppressExpires} onChange={(event) => setSuppressExpires(event.target.value)} />
                        </Field>
                        <FieldRoot orientation="horizontal" className="items-center gap-2">
                            <Checkbox
                                id="suppress-cancel-runs"
                                checked={suppressCancelRuns}
                                onCheckedChange={(checked) => setSuppressCancelRuns(checked === true)}
                            />
                            <FieldLabel htmlFor="suppress-cancel-runs">
                                Cancel open journey runs for this profile
                            </FieldLabel>
                        </FieldRoot>
                        <ProblemAlert error={suppressError} />
                        <DialogFooter>
                            <Button type="button" variant="outline" onClick={() => setSuppressOpen(false)} disabled={suppressBusy}>
                                Cancel
                            </Button>
                            <Button type="submit" disabled={suppressBusy}>
                                {suppressBusy ? 'Suppressing…' : 'Suppress profile'}
                            </Button>
                        </DialogFooter>
                    </form>
                </DialogContent>
            </Dialog>

            <Dialog open={consentOpen} onOpenChange={setConsentOpen}>
                <DialogContent>
                    <DialogHeader>
                        <DialogTitle>Record consent</DialogTitle>
                        <DialogDescription>
                            Appends a consent record. The latest record per channel and purpose is the effective consent.
                        </DialogDescription>
                    </DialogHeader>
                    <form onSubmit={runConsent} className="space-y-4">
                        <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
                            <Field label="Channel" htmlFor="consent-channel" error={fieldMessage(consentError, 'channel')}>
                                <NativeSelect
                                    id="consent-channel"
                                    value={consentChannel}
                                    onChange={(event) => setConsentChannel(event.target.value)}
                                    className="w-full"
                                >
                                    <NativeSelectOption value="email">email</NativeSelectOption>
                                    <NativeSelectOption value="sms">sms</NativeSelectOption>
                                    <NativeSelectOption value="webhook">webhook</NativeSelectOption>
                                </NativeSelect>
                            </Field>
                            <Field label="Status" htmlFor="consent-status" error={fieldMessage(consentError, 'status')}>
                                <NativeSelect
                                    id="consent-status"
                                    value={consentStatus}
                                    onChange={(event) => setConsentStatus(event.target.value)}
                                    className="w-full"
                                >
                                    <NativeSelectOption value="granted">granted</NativeSelectOption>
                                    <NativeSelectOption value="denied">denied</NativeSelectOption>
                                    <NativeSelectOption value="revoked">revoked</NativeSelectOption>
                                </NativeSelect>
                            </Field>
                        </div>
                        <Field label="Purpose" htmlFor="consent-purpose" hint="snake_case, e.g. marketing, transactional." error={fieldMessage(consentError, 'purpose')}>
                            <Input id="consent-purpose" value={consentPurpose} onChange={(event) => setConsentPurpose(event.target.value)} maxLength={100} required />
                        </Field>
                        <Field label="Source" htmlFor="consent-source" error={fieldMessage(consentError, 'source')}>
                            <NativeSelect
                                id="consent-source"
                                value={consentSource}
                                onChange={(event) => setConsentSource(event.target.value)}
                                className="w-full"
                            >
                                <NativeSelectOption value="api">api</NativeSelectOption>
                                <NativeSelectOption value="webhook">webhook</NativeSelectOption>
                                <NativeSelectOption value="import">import</NativeSelectOption>
                                <NativeSelectOption value="system">system</NativeSelectOption>
                            </NativeSelect>
                        </Field>
                        <ProblemAlert error={consentError} />
                        <DialogFooter>
                            <Button type="button" variant="outline" onClick={() => setConsentOpen(false)} disabled={consentBusy}>
                                Cancel
                            </Button>
                            <Button type="submit" disabled={consentBusy || !consentPurpose.trim()}>
                                {consentBusy ? 'Recording…' : 'Record consent'}
                            </Button>
                        </DialogFooter>
                    </form>
                </DialogContent>
            </Dialog>

            <Dialog open={dsarOpen} onOpenChange={setDsarOpen}>
                <DialogContent>
                    <DialogHeader>
                        <DialogTitle>Export profile data (DSAR)</DialogTitle>
                        <DialogDescription>
                            Generates a JSON or CSV bundle of this profile&apos;s data. The download link expires after 7 days.
                        </DialogDescription>
                    </DialogHeader>
                    <form onSubmit={runDsar} className="space-y-4">
                        <Field label="Format" htmlFor="dsar-format">
                            <NativeSelect
                                id="dsar-format"
                                value={dsarFormat}
                                onChange={(event) => setDsarFormat(event.target.value === 'csv' ? 'csv' : 'json')}
                                className="w-full"
                            >
                                <NativeSelectOption value="json">json</NativeSelectOption>
                                <NativeSelectOption value="csv">csv</NativeSelectOption>
                            </NativeSelect>
                        </Field>
                        {dsarExport ? (
                            <div className="rounded-md border bg-muted/40 p-3 text-sm">
                                <p>
                                    export_id: <code className="font-mono text-xs">{dsarExport.export_id}</code>
                                </p>
                                <p className="mt-1">status: <StatusBadge value={dsarExport.status} /></p>
                                {dsarExport.download_url ? (
                                    <p className="mt-2">
                                        <a className="text-primary underline-offset-4 hover:underline" href={dsarExport.download_url}>
                                            Download {dsarExport.format ?? dsarFormat}
                                        </a>
                                    </p>
                                ) : null}
                            </div>
                        ) : null}
                        <ProblemAlert error={dsarError} />
                        <DialogFooter>
                            <Button type="button" variant="outline" onClick={() => setDsarOpen(false)} disabled={dsarBusy}>
                                Close
                            </Button>
                            <Button type="submit" disabled={dsarBusy}>
                                {dsarBusy ? 'Generating…' : 'Create export'}
                            </Button>
                        </DialogFooter>
                    </form>
                </DialogContent>
            </Dialog>

            <ConfirmDialog
                open={eraseOpen}
                onOpenChange={setEraseOpen}
                title="Erase this profile?"
                description={
                    <span>
                        Type the user_id to confirm. This schedules the erasure saga: identifiers, events, memberships and PII vault keys are destroyed. This cannot be undone.
                    </span>
                }
                confirmLabel="Erase profile"
                expectedText={userId}
                busy={eraseBusy}
                error={eraseError?.detail ?? null}
                onConfirm={() => void runErase()}
            />
        </DashboardLayout>
    );
}
