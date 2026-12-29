import { DotsThreeIcon } from '@phosphor-icons/react';
import { Link } from '@inertiajs/react';

import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../ui/table';
import type { TopJourney } from './types';

function JourneyStatusBadge({ status }: { status?: string }) {
    if (status === 'active') {
        return (
            <span className="rounded-sm bg-success-tint px-2 py-1 text-[12px] leading-none text-on-success-tint">
                Published
            </span>
        );
    }
    if (status === 'paused') {
        return (
            <span className="rounded-sm bg-warning-tint px-2 py-1 text-[12px] leading-none text-on-warning-tint">
                Paused
            </span>
        );
    }
    if (status === 'archived') {
        return (
            <span className="rounded-sm bg-muted px-2 py-1 text-[12px] leading-none text-muted-foreground">
                Archived
            </span>
        );
    }
    return (
        <span className="rounded-sm bg-muted px-2 py-1 text-[12px] leading-none text-muted-foreground">
            {status ? status.replace(/_/g, ' ') : 'Draft'}
        </span>
    );
}

export function ActiveJourneys({
    journeys,
    statusById,
    unavailable,
    range,
}: {
    journeys: TopJourney[];
    statusById: ReadonlyMap<string, string | undefined>;
    unavailable: boolean;
    range: string;
}) {
    return (
        <article className="flex flex-col overflow-hidden rounded-md border border-border bg-card lg:col-span-7">
            <header className="flex items-center justify-between border-b border-border px-4 py-3">
                <div>
                    <h2 className="font-heading text-[15px] leading-5 font-semibold text-foreground">
                        Active Journeys
                    </h2>
                    <p className="text-[12px] text-muted-foreground">Top automated flows by {range} entry volume</p>
                </div>
                <Link href="/journeys" className="text-[12px] font-medium text-on-primary-tint hover:underline">
                    Open Canvas
                </Link>
            </header>
            {unavailable ? (
                <p role="status" className="border-b border-border p-4 text-sm text-muted-foreground">
                    Journey metrics are temporarily unavailable.
                </p>
            ) : journeys.length === 0 ? (
                <p className="p-4 text-sm text-muted-foreground">No journey entries in this window.</p>
            ) : (
                <div className="overflow-x-auto">
                    <Table>
                        <caption className="sr-only">Active journeys by entry volume</caption>
                        <TableHeader>
                            <TableRow>
                                <TableHead scope="col">Journey</TableHead>
                                <TableHead scope="col">Status</TableHead>
                                <TableHead scope="col" className="text-right">
                                    Entered
                                </TableHead>
                                <TableHead scope="col" className="text-right">
                                    Conversion
                                </TableHead>
                                <TableHead scope="col">
                                    <span className="sr-only">Actions</span>
                                </TableHead>
                            </TableRow>
                        </TableHeader>
                        <TableBody>
                            {journeys.map((journey) => {
                                const href = `/journeys/${journey.journey_id}`;
                                return (
                                    <TableRow key={`${journey.journey_id}-${journey.version}`}>
                                        <TableCell>
                                            <Link
                                                href={href}
                                                className="text-[13px] font-medium text-foreground underline-offset-4 hover:underline"
                                            >
                                                {journey.name}
                                            </Link>
                                            <span className="ml-1 text-[11px] text-muted-foreground">
                                                v{journey.version}
                                            </span>
                                        </TableCell>
                                        <TableCell>
                                            <JourneyStatusBadge
                                                status={
                                                    statusById.get(journey.journey_id) ?? journey.status ?? undefined
                                                }
                                            />
                                        </TableCell>
                                        <TableCell className="text-right text-[13px] tabular-nums">
                                            {journey.entered.toLocaleString()}
                                        </TableCell>
                                        <TableCell className="text-right text-[13px] tabular-nums">
                                            {journey.conversion_rate != null
                                                ? `${(journey.conversion_rate * 100).toFixed(1)}%`
                                                : '—'}
                                        </TableCell>
                                        <TableCell className="px-2 text-right">
                                            <Link
                                                href={href}
                                                aria-label={`Open ${journey.name} actions`}
                                                title="Open journey canvas"
                                                className="inline-flex size-7 items-center justify-center rounded-sm text-muted-foreground hover:bg-muted hover:text-foreground"
                                            >
                                                <DotsThreeIcon className="size-4" aria-hidden="true" />
                                            </Link>
                                        </TableCell>
                                    </TableRow>
                                );
                            })}
                        </TableBody>
                    </Table>
                </div>
            )}
        </article>
    );
}
