import * as React from 'react';

import type { ImportErrorRow, JsonObject } from '../../lib/types';
import { Card } from '../ui/card';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../ui/table';
import { formatImportErrorRow } from './errorRows';

/**
 * Row-level DLQ table matching the reference: Line / External ID / Field /
 * Raw Value / Error Reason, with a download footer. Raw values stay as the
 * server-redacted text; pagination controls are supplied by the caller.
 */
export function ImportErrorsTable({
    importId,
    rows,
    total,
    byCode,
    footerActions,
}: {
    importId: string;
    rows: ImportErrorRow[];
    total: number;
    byCode?: JsonObject;
    footerActions?: React.ReactNode;
}) {
    const codeEntries = byCode ? Object.entries(byCode) : [];
    return (
        <Card className="gap-0 overflow-hidden py-0">
            <div className="flex flex-wrap items-start justify-between gap-2 border-b border-border px-4 py-3">
                <div className="min-w-0">
                    <h2 className="font-heading text-[15px] leading-5 font-semibold text-foreground">
                        Dry-Run Validation Errors ({total.toLocaleString()})
                    </h2>
                    <p className="mt-0.5 text-[12px] text-muted-foreground">
                        Rows below will be routed to the import DLQ unless fixed in source. Raw values are redacted text
                        only; fixing bad rows means a new import.
                    </p>
                    {codeEntries.length > 0 ? (
                        <p className="mt-1.5 flex flex-wrap gap-1.5 text-[11px] text-muted-foreground tabular-nums">
                            {codeEntries.map(([code, count]) => (
                                <span
                                    key={code}
                                    className="rounded-sm bg-muted px-1.5 py-0.5 font-mono text-on-destructive-tint"
                                >
                                    {code}: {typeof count === 'number' ? count.toLocaleString() : String(count)}
                                </span>
                            ))}
                        </p>
                    ) : null}
                </div>
            </div>
            {rows.length > 0 ? (
                <Table>
                    <caption className="sr-only">Import validation errors</caption>
                    <TableHeader>
                        <TableRow className="bg-surface">
                            <TableHead scope="col">Line</TableHead>
                            <TableHead scope="col">External ID</TableHead>
                            <TableHead scope="col">Field</TableHead>
                            <TableHead scope="col">Raw Value</TableHead>
                            <TableHead scope="col">Error Reason</TableHead>
                        </TableRow>
                    </TableHeader>
                    <TableBody>
                        {rows.map((row) => {
                            const f = formatImportErrorRow(row);
                            return (
                                <TableRow key={row.error_id}>
                                    <TableCell className="px-3 py-2 align-top">
                                        <span className="font-mono text-[12px] text-muted-foreground tabular-nums">
                                            {f.line}
                                        </span>
                                        {f.fileName ? (
                                            <span className="block max-w-40 truncate font-mono text-[10px] text-muted-foreground">
                                                {f.fileName}
                                            </span>
                                        ) : null}
                                    </TableCell>
                                    <TableCell className="px-3 py-2 align-top font-mono text-xs">
                                        {f.externalId}
                                    </TableCell>
                                    <TableCell className="px-3 py-2 align-top font-mono text-xs">{f.field}</TableCell>
                                    <TableCell className="max-w-56 px-3 py-2 align-top">
                                        <span
                                            title={row.raw_row ?? undefined}
                                            className="block truncate font-mono text-xs text-muted-foreground"
                                        >
                                            {f.rawValue}
                                        </span>
                                        {row.raw_row_truncated ? (
                                            <span className="mt-0.5 block text-[10px] text-muted-foreground">
                                                truncated
                                            </span>
                                        ) : null}
                                    </TableCell>
                                    <TableCell className="px-3 py-2 align-top">
                                        <span className="inline-block rounded-sm bg-destructive-tint px-2 py-1 text-[12px] leading-tight text-on-destructive-tint">
                                            {f.reason}
                                        </span>
                                        {f.code ? (
                                            <span className="mt-1 block font-mono text-[10px] text-muted-foreground">
                                                {f.code}
                                            </span>
                                        ) : null}
                                    </TableCell>
                                </TableRow>
                            );
                        })}
                    </TableBody>
                </Table>
            ) : (
                <p className="px-4 py-6 text-center text-sm text-muted-foreground">
                    No validation errors recorded for this import.
                </p>
            )}
            <div className="flex min-h-11 flex-wrap items-center justify-between gap-2 border-t border-border bg-surface px-4 py-2 text-[12px] text-muted-foreground">
                <span className="tabular-nums">
                    {rows.length > 0
                        ? `Showing 1–${rows.length.toLocaleString()} of ${total.toLocaleString()} validation errors`
                        : `${total.toLocaleString()} validation errors`}
                </span>
                <div className="flex flex-wrap items-center gap-2 [&>div]:mt-0">
                    {total > 0 ? (
                        <>
                            <a
                                href={`/v1/imports/${importId}/errors/export?format=csv`}
                                className="inline-flex h-7 items-center rounded-sm border border-border bg-card px-2 text-[12px] font-medium text-foreground hover:bg-muted"
                            >
                                Download Error CSV
                            </a>
                            <a
                                href={`/v1/imports/${importId}/errors/export?format=jsonl`}
                                className="inline-flex h-7 items-center rounded-sm px-2 text-[12px] font-medium text-muted-foreground hover:text-foreground"
                            >
                                JSONL
                            </a>
                        </>
                    ) : null}
                    {footerActions}
                </div>
            </div>
        </Card>
    );
}
