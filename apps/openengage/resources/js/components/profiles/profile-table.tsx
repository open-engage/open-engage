import type { ProfileDirectoryRow } from '../../lib/types';
import { Button } from '../ui/button';
import { Checkbox } from '../ui/checkbox';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../ui/table';
import { ShortId } from '../shared';
import { cn } from '../../lib/utils';
import {
    attributeEntries,
    consentBadgeForRow,
    headingTitle,
    identifierDisplay,
    relativeShort,
    shortIdText,
} from './profile-utils';

interface Props {
    rows: ProfileDirectoryRow[];
    total: number;
    offset: number;
    limit: number;
    page: number;
    pageCount: number;
    loading: boolean;
    canManage: boolean;
    selected: ReadonlySet<string>;
    allSelected: boolean;
    onToggleAll: (checked: boolean) => void;
    onToggleRow: (userId: string, checked: boolean) => void;
    onOpen: (userId: string, label: string) => void;
    onPage: (nextOffset: number) => void;
}

function MobileRowSummary({ row }: { row: ProfileDirectoryRow }) {
    const consent = consentBadgeForRow(row);
    const segments = row.segment_names ?? [];
    return (
        <div className="mt-2 flex flex-col gap-1.5 whitespace-normal break-words md:hidden">
            {(row.contacts?.email || row.contacts?.phone) && (
                <p className="break-all text-xs text-muted-foreground">
                    {[row.contacts.email, row.contacts.phone].filter(Boolean).join(' · ')}
                </p>
            )}
            <p className="flex flex-wrap items-center gap-1.5">
                <span className="text-[10px] font-medium tracking-wider text-muted-foreground uppercase">Consent</span>
                <span className={cn('rounded-sm px-2 py-1 text-[12px] leading-none', consent.className)}>
                    {consent.label}
                </span>
            </p>
            <p className="flex flex-wrap items-center gap-1.5">
                <span className="text-[10px] font-medium tracking-wider text-muted-foreground uppercase">Segments</span>
                {segments.length === 0 ? (
                    <span className="text-[12px] text-muted-foreground">—</span>
                ) : (
                    segments.slice(0, 3).map((name) => (
                        <span
                            key={name}
                            className="truncate rounded-sm bg-muted px-2 py-1 text-[12px] leading-none text-foreground"
                        >
                            {name}
                        </span>
                    ))
                )}
            </p>
            <p className="text-[12px] text-muted-foreground tabular-nums">
                <span className="mr-1.5 text-[10px] font-medium tracking-wider uppercase">Last event</span>
                {row.last_event?.type ? `${row.last_event.type} · ${relativeShort(row.last_event.occurred_at)}` : '—'}
            </p>
        </div>
    );
}

export function ProfileTable({
    rows,
    total,
    offset,
    limit,
    page,
    pageCount,
    loading,
    canManage,
    selected,
    allSelected,
    onToggleAll,
    onToggleRow,
    onOpen,
    onPage,
}: Props) {
    return (
        <div className="overflow-hidden rounded-md border border-border bg-card">
            <div className="overflow-x-auto">
                <Table className="max-md:table-fixed">
                    <caption className="sr-only">Profiles</caption>
                    <TableHeader>
                        <TableRow>
                            <TableHead scope="col" className="w-10 px-4">
                                <Checkbox
                                    aria-label="Select all profiles on this page"
                                    checked={allSelected}
                                    disabled={!canManage}
                                    onCheckedChange={(checked) => onToggleAll(checked === true)}
                                />
                            </TableHead>
                            <TableHead scope="col">Identifier</TableHead>
                            <TableHead scope="col" className="hidden md:table-cell">
                                Contact
                            </TableHead>
                            <TableHead scope="col" className="hidden md:table-cell">
                                Segments
                            </TableHead>
                            <TableHead scope="col" className="hidden md:table-cell">
                                Consent
                            </TableHead>
                            <TableHead scope="col" className="hidden text-right md:table-cell">
                                Last Event
                            </TableHead>
                        </TableRow>
                    </TableHeader>
                    <TableBody>
                        {rows.map((row) => {
                            const attrs = attributeEntries(row.attributes);
                            const isSelected = selected.has(row.user_id);
                            const consent = consentBadgeForRow(row);
                            const identifier = identifierDisplay(row);
                            return (
                                <TableRow
                                    key={row.user_id}
                                    data-state={isSelected ? 'selected' : undefined}
                                    onClick={() => onOpen(row.user_id, headingTitle(row))}
                                    className={cn(
                                        'cursor-pointer transition-colors',
                                        isSelected
                                            ? 'bg-primary-tint/30 hover:bg-primary-tint/50'
                                            : 'hover:bg-muted/50',
                                    )}
                                >
                                    <TableCell className="w-10 px-4" onClick={(event) => event.stopPropagation()}>
                                        <Checkbox
                                            aria-label={`Select profile ${headingTitle(row)}`}
                                            checked={isSelected}
                                            disabled={!canManage}
                                            onCheckedChange={(checked) => onToggleRow(row.user_id, checked === true)}
                                        />
                                    </TableCell>
                                    <TableCell className="min-w-0 px-4 py-2">
                                        <button
                                            type="button"
                                            title={row.user_id}
                                            onClick={(event) => {
                                                event.stopPropagation();
                                                onOpen(row.user_id, headingTitle(row));
                                            }}
                                            className="block max-w-full truncate text-left text-[13px] font-medium text-foreground underline-offset-4 hover:underline focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                                        >
                                            {identifier.primaryIsId
                                                ? shortIdText(identifier.primary)
                                                : identifier.primary}
                                        </button>
                                        {identifier.secondaryId ? (
                                            <p className="font-mono text-[12px] text-muted-foreground">
                                                <ShortId value={identifier.secondaryId} />
                                            </p>
                                        ) : null}
                                        {row.tags && row.tags.length > 0 ? (
                                            <div className="mt-1 flex flex-wrap gap-1" aria-label="Tags">
                                                {row.tags.map((tag) => (
                                                    <span
                                                        key={tag}
                                                        className="rounded-sm bg-muted px-1.5 py-0.5 text-[10px]"
                                                    >
                                                        {tag}
                                                    </span>
                                                ))}
                                            </div>
                                        ) : null}
                                        {attrs.length > 0 ? (
                                            <p className="mt-0.5 max-w-64 truncate text-[10px] text-muted-foreground">
                                                {attrs.map(([key, value]) => `${key}=${value}`).join(' · ')}
                                            </p>
                                        ) : null}
                                        {row.merged_into ? (
                                            <p
                                                className="mt-0.5 text-[10px] text-muted-foreground"
                                                onClick={(event) => event.stopPropagation()}
                                            >
                                                merged into{' '}
                                                <ShortId
                                                    value={row.merged_into}
                                                    href={`/profiles/${row.merged_into}`}
                                                />
                                            </p>
                                        ) : null}
                                        <MobileRowSummary row={row} />
                                    </TableCell>
                                    <TableCell className="hidden min-w-0 px-4 py-2 md:table-cell">
                                        {row.contacts?.email || row.contacts?.phone ? (
                                            <div className="flex min-w-0 flex-col gap-0.5">
                                                {row.contacts?.email ? (
                                                    <span className="break-all text-[13px] text-foreground">
                                                        {row.contacts.email}
                                                    </span>
                                                ) : null}
                                                {row.contacts?.phone ? (
                                                    <span className="text-[12px] text-muted-foreground tabular-nums">
                                                        {row.contacts.phone}
                                                    </span>
                                                ) : null}
                                            </div>
                                        ) : (
                                            <span className="text-xs text-muted-foreground">—</span>
                                        )}
                                    </TableCell>
                                    <TableCell className="hidden px-4 py-2 md:table-cell">
                                        {(row.segment_names ?? []).length === 0 ? (
                                            <span className="text-xs text-muted-foreground">—</span>
                                        ) : (
                                            <div className="flex max-w-56 flex-wrap gap-1">
                                                {(row.segment_names ?? []).slice(0, 3).map((name) => (
                                                    <span
                                                        key={name}
                                                        className="truncate rounded-sm bg-muted px-2 py-1 text-[12px] leading-none text-foreground"
                                                    >
                                                        {name}
                                                    </span>
                                                ))}
                                            </div>
                                        )}
                                    </TableCell>
                                    <TableCell className="hidden px-4 py-2 md:table-cell">
                                        <span
                                            className={cn(
                                                'rounded-sm px-2 py-1 text-[12px] leading-none',
                                                consent.className,
                                            )}
                                        >
                                            {consent.label}
                                        </span>
                                    </TableCell>
                                    <TableCell className="hidden px-4 py-2 text-right text-[12px] text-muted-foreground tabular-nums md:table-cell">
                                        {row.last_event?.type ? (
                                            <>
                                                {row.last_event.type} · {relativeShort(row.last_event.occurred_at)}
                                            </>
                                        ) : (
                                            '—'
                                        )}
                                    </TableCell>
                                </TableRow>
                            );
                        })}
                    </TableBody>
                </Table>
            </div>
            <div className="flex min-h-11 flex-wrap items-center justify-between gap-x-3 gap-y-2 border-t border-border bg-surface px-4 py-2 text-[12px] text-muted-foreground">
                <span className="tabular-nums">
                    Showing {total === 0 ? 0 : offset + 1}–{Math.min(offset + rows.length, total)} of{' '}
                    {total.toLocaleString()} profiles
                </span>
                <div className="flex items-center gap-1">
                    <Button
                        type="button"
                        variant="outline"
                        size="sm"
                        className="h-7 px-2 text-[12px]"
                        disabled={offset <= 0 || loading}
                        onClick={() => onPage(offset - limit)}
                    >
                        Previous
                    </Button>
                    <span className="px-1 tabular-nums" aria-live="polite">
                        Page {page} of {pageCount}
                    </span>
                    <Button
                        type="button"
                        variant="outline"
                        size="sm"
                        className="h-7 px-2 text-[12px]"
                        disabled={page >= pageCount || loading}
                        onClick={() => onPage(offset + limit)}
                    >
                        Next
                    </Button>
                </div>
            </div>
        </div>
    );
}
