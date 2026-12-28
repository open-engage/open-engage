import * as React from 'react';

import { Head, Link, router } from '@inertiajs/react';
import { Eye, EyeOff } from 'lucide-react';

import DashboardLayout from '../../layouts/DashboardLayout';
import type { Consent, ErrorInfo, PageList, Profile, ProfileEvent, SendRecord, SessionInfo } from '../../lib/types';
import { Alert, AlertDescription, AlertTitle } from '../../components/ui/alert';
import { Badge } from '../../components/ui/badge';
import { Button } from '../../components/ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../../components/ui/card';
import { Input } from '../../components/ui/input';
import { Label } from '../../components/ui/label';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '../../components/ui/tabs';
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

export default function ProfileDetail(props: Props) {
    const { profile, erased, error, session } = props;
    const userId = profile?.user_id ?? props.user_id ?? '';
    const canUnmask = Boolean(session?.can_unmask);
    const unmasked = Boolean(profile?.pii_unmasked);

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
                            {canUnmask ? (
                                <Button type="button" variant="outline" size="sm" onClick={toggleUnmask}>
                                    {unmasked ? (
                                        <>
                                            <EyeOff className="h-4 w-4" aria-hidden="true" /> Hide PII
                                        </>
                                    ) : (
                                        <>
                                            <Eye className="h-4 w-4" aria-hidden="true" /> Unmask
                                        </>
                                    )}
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
                                    <div className="mb-4 flex items-center gap-3 text-sm">
                                        <span className="text-muted-foreground">
                                            {props.consents?.history ? 'Full history' : 'Latest per channel/purpose'}
                                        </span>
                                        <Link
                                            href={`/profiles/${userId}?history=${props.consents?.history ? 'false' : 'true'}`}
                                            className="text-primary underline-offset-4 hover:underline"
                                        >
                                            {props.consents?.history ? 'Show latest only' : 'Show history'}
                                        </Link>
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
        </DashboardLayout>
    );
}
