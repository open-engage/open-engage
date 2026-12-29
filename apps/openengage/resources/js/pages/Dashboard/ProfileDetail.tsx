import * as React from 'react';

import { Head, router } from '@inertiajs/react';
import { DownloadSimpleIcon, EyeIcon, EyeSlashIcon, GitMergeIcon, ShieldSlashIcon } from '@phosphor-icons/react';

import DashboardLayout from '../../layouts/DashboardLayout';
import { usePermissions } from '../../lib/session';
import type { Consent, ErrorInfo, PageList, Profile, ProfileEvent, SendRecord, SessionInfo } from '../../lib/types';
import { Alert, AlertDescription, AlertTitle } from '../../components/ui/alert';
import { Badge } from '../../components/ui/badge';
import { Button } from '../../components/ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../../components/ui/card';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table';
import { ConsentDialog } from '../../components/profiles/consent-dialog';
import { DsarDialog } from '../../components/profiles/dsar-dialog';
import { ErasureDialog } from '../../components/profiles/erasure-dialog';
import { MergeDialog, UnmergeDialog } from '../../components/profiles/merge-dialog';
import { ProfileTimeline } from '../../components/profiles/profile-timeline';
import { SuppressionDialog } from '../../components/profiles/suppression-dialog';
import {
    CopyButton,
    DefinitionList,
    ErrorState,
    JsonView,
    PageHeader,
    ShortId,
    StatCard,
    StatusBadge,
    Ts,
    asObject,
} from '../../components/shared';
import { headingTitle, profileLabel } from '../../components/profiles/profile-utils';

interface Props {
    profile: Profile | null;
    erased?: boolean;
    active_devices?: number;
    user_id?: string;
    events?: PageList<ProfileEvent>;
    consents?: PageList<Consent> & { history?: boolean };
    sends?: PageList<SendRecord>;
    filters?: { type?: string | null; from?: string | null; to?: string | null };
    include_pii?: boolean;
    error?: ErrorInfo;
    session?: SessionInfo;
}

export default function ProfileDetail(props: Props) {
    const { profile, erased, error } = props;
    const { csrf, canManage, canErase, canUnmask } = usePermissions();
    const userId = profile?.user_id ?? props.user_id ?? '';
    const unmasked = Boolean(profile?.pii_unmasked);

    const [mergeOpen, setMergeOpen] = React.useState(false);
    const [unmergeOpen, setUnmergeOpen] = React.useState(false);
    const [suppressOpen, setSuppressOpen] = React.useState(false);
    const [consentOpen, setConsentOpen] = React.useState(false);
    const [eraseOpen, setEraseOpen] = React.useState(false);
    const [dsarOpen, setDsarOpen] = React.useState(false);

    const toggleUnmask = () => {
        if (unmasked) {
            router.visit(`/profiles/${userId}`);
        } else {
            router.get(`/profiles/${userId}`, { include_pii: 'true' });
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
                                This profile has been erased. No identifiers, attributes, or events are available for{' '}
                                <code className="font-mono text-xs">{userId}</code>.
                            </p>
                        </AlertDescription>
                    </Alert>
                </>
            ) : profile ? (
                <>
                    <PageHeader title={headingTitle(profile)} description={profile.user_id}>
                        <StatusBadge value={profile.status} />
                        {profile.merged_into ? <Badge variant="outline">merged</Badge> : null}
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
                            <Button type="button" variant="outline" size="sm" onClick={() => setDsarOpen(true)}>
                                <DownloadSimpleIcon data-icon="inline-start" aria-hidden="true" /> Export data
                            </Button>
                        ) : null}
                        {canErase ? (
                            <Button type="button" variant="destructive" size="sm" onClick={() => setEraseOpen(true)}>
                                Erase profile
                            </Button>
                        ) : null}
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
                            <AlertDescription>Reasons: {profile.suppression_reasons?.join(', ')}</AlertDescription>
                        </Alert>
                    ) : null}

                    <section
                        aria-label="Profile summary"
                        className="mb-6 grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-4"
                    >
                        <StatCard
                            label="Events recorded"
                            value={(profile.event_count ?? props.events?.data.length ?? 0).toLocaleString()}
                            hint="Unified timeline entries"
                        />
                        <StatCard
                            label="Identifiers"
                            value={profile.identifiers.length.toLocaleString()}
                            hint="Linked identifiers"
                        />
                        <StatCard
                            label="Consents (this page)"
                            value={(props.consents?.data.length ?? 0).toLocaleString()}
                            hint={`${(props.consents?.data ?? []).filter((consent) => consent.status === 'granted').length} granted on this page`}
                        />
                        <StatCard
                            label="Sends (this page)"
                            value={(props.sends?.data.length ?? 0).toLocaleString()}
                            hint={
                                props.sends?.next_cursor
                                    ? 'Older sends are available with Next page'
                                    : 'No older sends on this profile'
                            }
                        />
                    </section>

                    <div className="grid gap-6 lg:grid-cols-3">
                        <div className="flex flex-col gap-6 lg:col-span-2">
                            <Card>
                                <CardHeader>
                                    <CardTitle>Identifiers</CardTitle>
                                    <CardDescription>Email and phone are masked unless unmasked above.</CardDescription>
                                </CardHeader>
                                <CardContent>
                                    {profile.identifiers.length === 0 ? (
                                        <p className="text-sm text-muted-foreground">No identifiers.</p>
                                    ) : (
                                        <Table>
                                            <caption className="sr-only">Profile identifiers</caption>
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
                                                        <TableCell className="font-mono text-xs">
                                                            {identifier.type}
                                                        </TableCell>
                                                        <TableCell className="font-mono text-xs">
                                                            {identifier.value}
                                                        </TableCell>
                                                        <TableCell>
                                                            <Ts value={identifier.created_at} />
                                                        </TableCell>
                                                    </TableRow>
                                                ))}
                                            </TableBody>
                                        </Table>
                                    )}
                                </CardContent>
                            </Card>

                            <Card>
                                <CardHeader>
                                    <CardTitle>Attributes</CardTitle>
                                    <CardDescription>
                                        Aggregated profile traits from identify and import writes.
                                    </CardDescription>
                                </CardHeader>
                                <CardContent>
                                    {Object.keys(asObject(profile.attributes)).length === 0 ? (
                                        <p className="text-sm text-muted-foreground">No attributes.</p>
                                    ) : (
                                        <DefinitionList
                                            items={Object.entries(asObject(profile.attributes)).map(([key, value]) => [
                                                key,
                                                typeof value === 'object' && value !== null
                                                    ? JSON.stringify(value)
                                                    : String(value),
                                            ])}
                                        />
                                    )}
                                    <div className="mt-4">
                                        <JsonView value={profile.attributes} label="Raw attributes JSON" />
                                    </div>
                                </CardContent>
                            </Card>
                        </div>

                        <div className="flex flex-col gap-6">
                            <Card>
                                <CardHeader>
                                    <CardTitle>Profile actions</CardTitle>
                                    <CardDescription>Identity resolution and suppression controls.</CardDescription>
                                </CardHeader>
                                <CardContent className="flex flex-col gap-2">
                                    {canManage ? (
                                        <>
                                            <Button
                                                type="button"
                                                variant="outline"
                                                size="sm"
                                                className="justify-start"
                                                onClick={() => setMergeOpen(true)}
                                            >
                                                <GitMergeIcon data-icon="inline-start" aria-hidden="true" /> Merge into
                                                another profile
                                            </Button>
                                            <Button
                                                type="button"
                                                variant="outline"
                                                size="sm"
                                                className="justify-start"
                                                onClick={() => setUnmergeOpen(true)}
                                            >
                                                Unmerge a previous merge
                                            </Button>
                                            <Button
                                                type="button"
                                                variant="outline"
                                                size="sm"
                                                className="justify-start"
                                                onClick={() => setSuppressOpen(true)}
                                            >
                                                <ShieldSlashIcon data-icon="inline-start" aria-hidden="true" /> Suppress
                                                profile
                                            </Button>
                                        </>
                                    ) : (
                                        <p className="text-sm text-muted-foreground">
                                            Requires the <code className="font-mono text-xs">admin</code> scope.
                                        </p>
                                    )}
                                </CardContent>
                            </Card>

                            <Card>
                                <CardHeader>
                                    <CardTitle>Lifecycle</CardTitle>
                                </CardHeader>
                                <CardContent>
                                    <DefinitionList
                                        items={[
                                            ['status', profile.status],
                                            ['anonymous_id', profile.anonymous_id ?? '—'],
                                            ['first_seen_at', <Ts key="f" value={profile.first_seen_at} />],
                                            ['last_seen_at', <Ts key="l" value={profile.last_seen_at} />],
                                            ['created_at', <Ts key="c" value={profile.created_at} />],
                                            [
                                                'merged_into',
                                                profile.merged_into ? (
                                                    <ShortId
                                                        value={profile.merged_into}
                                                        href={`/profiles/${profile.merged_into}`}
                                                    />
                                                ) : (
                                                    '—'
                                                ),
                                            ],
                                        ]}
                                    />
                                </CardContent>
                            </Card>
                        </div>
                    </div>

                    <ProfileTimeline
                        userId={userId}
                        events={props.events}
                        consents={props.consents}
                        sends={props.sends}
                        filters={props.filters}
                        canManage={canManage}
                        onRecordConsent={() => setConsentOpen(true)}
                    />

                    <MergeDialog userId={userId} csrf={csrf} open={mergeOpen} onOpenChange={setMergeOpen} />
                    <UnmergeDialog csrf={csrf} open={unmergeOpen} onOpenChange={setUnmergeOpen} />
                    <SuppressionDialog userId={userId} csrf={csrf} open={suppressOpen} onOpenChange={setSuppressOpen} />
                    <ConsentDialog userId={userId} csrf={csrf} open={consentOpen} onOpenChange={setConsentOpen} />
                    <DsarDialog userId={userId} csrf={csrf} open={dsarOpen} onOpenChange={setDsarOpen} />
                    <ErasureDialog
                        userId={userId}
                        csrf={csrf}
                        open={eraseOpen}
                        onOpenChange={setEraseOpen}
                        displayName={profile ? profileLabel(profile) : userId}
                        eventCount={profile?.event_count ?? props.events?.data.length ?? 0}
                        tokenCount={props.active_devices ?? 0}
                    />
                </>
            ) : null}
        </DashboardLayout>
    );
}
