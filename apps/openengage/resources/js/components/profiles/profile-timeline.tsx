import * as React from 'react';

import { Link } from '@inertiajs/react';

import type { Consent, PageList, ProfileEvent, SendRecord } from '../../lib/types';
import { Button } from '../ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../ui/card';
import { Input } from '../ui/input';
import { Label } from '../ui/label';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../ui/table';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '../ui/tabs';
import { EmptyState, JsonView, NextPage, ShortId, StatusBadge, Ts, asObject } from '../shared';
import { SendReason } from '../delivery/SendReasonView';

interface Props {
    userId: string;
    events?: PageList<ProfileEvent>;
    consents?: PageList<Consent> & { history?: boolean };
    sends?: PageList<SendRecord>;
    filters?: { type?: string | null; from?: string | null; to?: string | null };
    canManage: boolean;
    onRecordConsent: () => void;
}

export function ProfileTimeline({ userId, events, consents, sends, filters, canManage, onRecordConsent }: Props) {
    return (
        <Card className="mt-6">
            <CardHeader>
                <CardTitle>Unified timeline</CardTitle>
                <CardDescription>Events, consent history, and sends for this profile.</CardDescription>
            </CardHeader>
            <CardContent>
                <Tabs defaultValue="events">
                    <TabsList aria-label="Profile sections" className="mb-4">
                        <TabsTrigger value="events">Events</TabsTrigger>
                        <TabsTrigger value="consents">Consents</TabsTrigger>
                        <TabsTrigger value="sends">Sends</TabsTrigger>
                    </TabsList>

                    <TabsContent value="events">
                        <form
                            method="get"
                            action={`/profiles/${userId}`}
                            className="mb-4 flex flex-wrap items-end gap-3"
                        >
                            <div className="flex flex-col gap-1">
                                <Label htmlFor="events-type">Event type</Label>
                                <Input
                                    id="events-type"
                                    name="type"
                                    defaultValue={filters?.type ?? ''}
                                    placeholder="e.g. order_completed"
                                    className="w-44"
                                />
                            </div>
                            <div className="flex flex-col gap-1">
                                <Label htmlFor="events-from">From (UTC)</Label>
                                <Input
                                    id="events-from"
                                    name="from"
                                    defaultValue={filters?.from ?? ''}
                                    placeholder="2026-12-29T00:00:00Z"
                                    className="w-52"
                                />
                            </div>
                            <div className="flex flex-col gap-1">
                                <Label htmlFor="events-to">To (UTC)</Label>
                                <Input
                                    id="events-to"
                                    name="to"
                                    defaultValue={filters?.to ?? ''}
                                    placeholder="2026-12-29T23:59:59Z"
                                    className="w-52"
                                />
                            </div>
                            <Button type="submit" variant="outline" size="sm">
                                Filter
                            </Button>
                            <p className="w-full text-[11px] text-muted-foreground">
                                Dates use ISO 8601 (RFC 3339), for example 2026-12-29T00:00:00Z. Invalid dates are
                                rejected and never silently show unfiltered events.
                            </p>
                        </form>
                        {events && events.data.length > 0 ? (
                            <>
                                <ol className="flex flex-col" aria-label="Unified event timeline">
                                    {events.data.map((event) => {
                                        const properties = Object.entries(asObject(event.properties));
                                        return (
                                            <li
                                                key={event.event_id}
                                                className="relative border-l border-border pb-5 pl-4 last:pb-0"
                                            >
                                                <span
                                                    aria-hidden="true"
                                                    className="absolute top-1.5 -left-[3.5px] size-1.5 rounded-full bg-primary"
                                                />
                                                <div className="flex flex-wrap items-baseline justify-between gap-2">
                                                    <p className="font-mono text-xs font-semibold">{event.type}</p>
                                                    <Ts value={event.occurred_at} />
                                                </div>
                                                <p className="mt-1 flex flex-wrap items-center gap-1.5 text-[11px] text-muted-foreground">
                                                    <span>
                                                        received <Ts value={event.received_at} />
                                                    </span>
                                                    <span aria-hidden="true">·</span>
                                                    <span>
                                                        event_id <ShortId value={event.event_id} />
                                                    </span>
                                                    {event.source ? (
                                                        <>
                                                            <span aria-hidden="true">·</span>
                                                            <span className="font-mono">{event.source}</span>
                                                        </>
                                                    ) : null}
                                                </p>
                                                {properties.length > 0 ? (
                                                    <div className="mt-2 flex flex-wrap gap-1">
                                                        {properties.slice(0, 6).map(([key, value]) => (
                                                            <span
                                                                key={key}
                                                                className="border border-border bg-muted/40 px-1.5 py-0.5 font-mono text-[10px] text-muted-foreground"
                                                            >
                                                                {key}:{' '}
                                                                {typeof value === 'object' && value !== null
                                                                    ? JSON.stringify(value)
                                                                    : String(value)}
                                                            </span>
                                                        ))}
                                                    </div>
                                                ) : null}
                                                <div className="mt-2">
                                                    <JsonView value={event.properties} label="Properties JSON" />
                                                </div>
                                            </li>
                                        );
                                    })}
                                </ol>
                                <NextPage nextCursor={events.next_cursor} />
                            </>
                        ) : (
                            <EmptyState title="No events" message="No events match this profile and filter." />
                        )}
                    </TabsContent>

                    <TabsContent value="consents">
                        <div className="mb-4 flex flex-wrap items-center gap-3 text-sm">
                            <span className="text-muted-foreground">
                                {consents?.history ? 'Full history' : 'Latest per channel/purpose'}
                            </span>
                            <Link
                                href={`/profiles/${userId}?history=${consents?.history ? 'false' : 'true'}`}
                                className="text-primary underline-offset-4 hover:underline"
                            >
                                {consents?.history ? 'Show latest only' : 'Show history'}
                            </Link>
                            {canManage ? (
                                <Button type="button" size="sm" onClick={onRecordConsent}>
                                    Record consent
                                </Button>
                            ) : null}
                        </div>
                        {consents && consents.data.length > 0 ? (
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
                                        {consents.data.map((consent) => (
                                            <TableRow key={consent.consent_id}>
                                                <TableCell>{consent.channel}</TableCell>
                                                <TableCell>{consent.purpose}</TableCell>
                                                <TableCell>
                                                    <StatusBadge value={consent.status} />
                                                </TableCell>
                                                <TableCell>{consent.source ?? '—'}</TableCell>
                                                <TableCell>
                                                    <Ts value={consent.recorded_at} />
                                                </TableCell>
                                            </TableRow>
                                        ))}
                                    </TableBody>
                                </Table>
                                <NextPage nextCursor={consents.next_cursor} />
                            </>
                        ) : (
                            <EmptyState title="No consents" message="No consent records for this profile." />
                        )}
                    </TabsContent>

                    <TabsContent value="sends">
                        {sends && sends.data.length > 0 ? (
                            <>
                            <Table>
                                <TableHeader>
                                    <TableRow>
                                        <TableHead scope="col" className="hidden md:table-cell">
                                            Created
                                        </TableHead>
                                        <TableHead scope="col" className="hidden md:table-cell">
                                            Channel
                                        </TableHead>
                                        <TableHead scope="col">Status</TableHead>
                                        <TableHead scope="col" className="hidden md:table-cell">
                                            Provider
                                        </TableHead>
                                        <TableHead scope="col" className="hidden md:table-cell">
                                            Attempts
                                        </TableHead>
                                    </TableRow>
                                </TableHeader>
                                <TableBody>
                                    {sends.data.map((send) => (
                                        <TableRow key={send.message_id}>
                                            <TableCell className="hidden md:table-cell">
                                                <Ts value={send.created_at} />
                                            </TableCell>
                                            <TableCell className="hidden md:table-cell">{send.channel}</TableCell>
                                            <TableCell className="align-top whitespace-normal">
                                                <div className="flex min-w-0 flex-col gap-1">
                                                    <p className="flex flex-wrap items-center gap-x-1.5 gap-y-0.5 text-xs text-muted-foreground md:hidden">
                                                        <span>{send.channel}</span>
                                                        <span aria-hidden="true">·</span>
                                                        <Ts value={send.created_at} />
                                                        <span aria-hidden="true">·</span>
                                                        <span className="break-all">{send.provider ?? '—'}</span>
                                                        <span aria-hidden="true">·</span>
                                                        <span>{send.attempts === 1 ? '1 attempt' : `${send.attempts ?? 0} attempts`}</span>
                                                    </p>
                                                    <StatusBadge value={send.status} />
                                                    <SendReason record={send} />
                                                </div>
                                            </TableCell>
                                            <TableCell className="hidden md:table-cell">{send.provider ?? '—'}</TableCell>
                                            <TableCell className="hidden md:table-cell">{send.attempts ?? 0}</TableCell>
                                        </TableRow>
                                    ))}
                                </TableBody>
                            </Table>
                            <NextPage nextCursor={sends.next_cursor} />
                            </>
                        ) : (
                            <EmptyState title="No sends" message="No messages have been sent to this profile." />
                        )}
                    </TabsContent>
                </Tabs>
            </CardContent>
        </Card>
    );
}
