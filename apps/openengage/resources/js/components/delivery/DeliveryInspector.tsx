import * as React from 'react';

import { CopyIcon, ProhibitIcon, WarningCircleIcon } from '@phosphor-icons/react';

import { toast } from '../../lib/toast';
import type { OutboundDelivery } from '../../lib/types';
import { cn } from '../../lib/utils';
import { DefinitionList, StatusBadge, Ts } from '../shared';
import { Badge } from '../ui/badge';
import { Button } from '../ui/button';
import { SheetDescription, SheetHeader, SheetTitle } from '../ui/sheet';
import { retryabilityView } from './retryability';

function shortId(id: string): string {
    return id.length > 12 ? `${id.slice(0, 4)}…${id.slice(-6)}` : id;
}

async function copyText(text: string, message: string) {
    try {
        await navigator.clipboard.writeText(text);
        toast.success(message);
    } catch {
        toast.error('Could not copy to clipboard.');
    }
}

/**
 * Payload inspector body for the delivery sheet: masked request fields and
 * allowlisted provider response get separate copy actions; unavailable data
 * shows an explanation instead of a fabricated body. Redaction is server-side.
 */
export function DeliveryInspector({
    delivery,
    canManage,
    onReplay,
    onDiscard,
}: {
    delivery: OutboundDelivery;
    canManage: boolean;
    onReplay: (delivery: OutboundDelivery) => void;
    onDiscard: (delivery: OutboundDelivery) => void;
}) {
    const view = retryabilityView(delivery);
    const requestAvailable = Boolean(delivery.request_preview?.available);
    const responseBody = delivery.response?.body_captured ? (delivery.response.body ?? '') : '';
    const responseHead = [
        `HTTP ${delivery.response?.status_code ?? delivery.response_code ?? '—'}`,
        ...Object.entries(delivery.response?.headers ?? {}).map(([name, value]) => `${name}: ${value}`),
    ].join('\n');
    const responseCopyText = [responseHead, responseBody].filter(Boolean).join('\n');
    const responseCopyable = Boolean(responseBody) || delivery.response?.status_code != null;

    return (
        <>
            <SheetHeader className="shrink-0 border-b border-border pl-5 pr-14 py-4 text-left">
                <SheetTitle className="break-all font-mono text-[15px] leading-5 font-semibold tracking-normal text-foreground normal-case">
                    {delivery.record_id}
                </SheetTitle>
                <SheetDescription className="text-[12px] text-muted-foreground">
                    {delivery.destination_name ?? delivery.channel ?? 'channel'} · HTTP{' '}
                    {delivery.response_code ?? delivery.last_status_code ?? '—'} · PII masked
                </SheetDescription>
            </SheetHeader>
            <div className="flex flex-1 flex-col gap-4 overflow-y-auto p-4">
                <div className="flex flex-wrap items-center gap-2">
                    <StatusBadge value={delivery.status} />
                    <Badge variant="secondary">{delivery.source === 'send' ? 'send ledger' : 'webhook'}</Badge>
                    {delivery.disposition ? <Badge variant="secondary">discarded</Badge> : null}
                    {delivery.replay_of ? (
                        <Badge variant="secondary">replay of {shortId(delivery.replay_of)}</Badge>
                    ) : null}
                </div>

                <div>
                    <div className="mb-1.5 flex items-center justify-between gap-2">
                        <h3 className="text-[12px] font-medium tracking-wide text-foreground">Request Payload</h3>
                        <Button
                            type="button"
                            variant="outline"
                            size="sm"
                            className="h-7 text-[11px]"
                            disabled={!requestAvailable}
                            onClick={() =>
                                void copyText(
                                    JSON.stringify(delivery.request_preview?.fields ?? {}, null, 2),
                                    'Copied masked request fields.',
                                )
                            }
                        >
                            <CopyIcon data-icon="inline-start" aria-hidden="true" />
                            Copy JSON
                        </Button>
                    </div>
                    {requestAvailable ? (
                        <>
                            <pre className="max-h-72 overflow-auto rounded-sm border border-border bg-surface p-3 font-mono text-[12px] leading-[18px] text-foreground">
                                {JSON.stringify(delivery.request_preview?.fields ?? {}, null, 2)}
                            </pre>
                            <p className="mt-1 text-[11px] text-muted-foreground">
                                {delivery.request_preview?.note}
                                {delivery.request_preview?.omitted_keys
                                    ? ` ${delivery.request_preview.omitted_keys} field(s) omitted.`
                                    : ''}
                            </p>
                        </>
                    ) : (
                        <p className="border border-dashed border-border p-3 text-xs text-muted-foreground">
                            No masked request preview is available for this record.
                        </p>
                    )}
                </div>

                <div>
                    <div className="mb-1.5 flex items-center justify-between gap-2">
                        <h3 className="text-[12px] font-medium tracking-wide text-foreground">Provider Response</h3>
                        <Button
                            type="button"
                            variant="outline"
                            size="sm"
                            className="h-7 text-[11px]"
                            disabled={!responseCopyable}
                            onClick={() => void copyText(responseCopyText, 'Copied provider response summary.')}
                        >
                            <CopyIcon data-icon="inline-start" aria-hidden="true" />
                            Copy
                        </Button>
                    </div>
                    {delivery.response?.body_captured ? (
                        <pre className="max-h-72 overflow-auto rounded-sm border border-destructive/30 bg-destructive-tint/40 p-3 font-mono text-[12px] leading-[18px] text-on-destructive-tint">
                            {[responseHead, responseBody, delivery.response.truncated ? '… (truncated)' : '']
                                .filter(Boolean)
                                .join('\n')}
                        </pre>
                    ) : (
                        <p className="border border-dashed border-border p-3 text-xs text-muted-foreground">
                            {delivery.response?.error ??
                                'No provider response was captured for this attempt. Only the status code and error text above are recorded.'}
                        </p>
                    )}
                    <p className="mt-1 flex items-start gap-1.5 text-[11px] text-muted-foreground">
                        <WarningCircleIcon className="mt-0.5 size-3.5 shrink-0" aria-hidden="true" />
                        Response bodies are allowlisted and bounded; raw secrets are never stored for the browser.
                    </p>
                </div>

                <div>
                    <h3 className="mb-1.5 text-[12px] font-medium tracking-wide text-foreground">
                        Headers &amp; Metadata
                    </h3>
                    <DefinitionList
                        items={[
                            [
                                'record_id',
                                <span key="id" className="break-all font-mono text-xs">
                                    {delivery.record_id}
                                </span>,
                            ],
                            ['source', delivery.source],
                            ['retryability', `${view.label} · ${view.hint}`],
                            ['destination', delivery.destination_name ?? delivery.destination_id ?? '—'],
                            [
                                'endpoint',
                                <span key="ep" className="break-all font-mono text-xs">
                                    {delivery.endpoint ?? '—'}
                                </span>,
                            ],
                            ['subject_id', delivery.subject_id ?? '—'],
                            [
                                'attempts',
                                `${delivery.attempts ?? 0}${delivery.max_attempts != null ? ` / ${delivery.max_attempts}` : ''}`,
                            ],
                            ['response status', delivery.response_code ?? delivery.last_status_code ?? '—'],
                            ['last_error', delivery.last_error ?? '—'],
                            ['due_at', <Ts key="due" value={delivery.due_at} />],
                            ['dead_lettered_at', <Ts key="dead" value={delivery.dead_lettered_at} />],
                            ['created_at', <Ts key="c" value={delivery.created_at} />],
                            ['updated_at', <Ts key="u" value={delivery.updated_at} />],
                        ]}
                    />
                    {delivery.disposition ? (
                        <div className={cn('mt-3 border border-border bg-muted/30 p-3 text-xs')}>
                            <p className="font-semibold">Operator disposition</p>
                            <p className="mt-1">{delivery.disposition.reason}</p>
                            <p className="mt-1 text-muted-foreground">
                                {delivery.disposition.actor ?? 'operator'} ·{' '}
                                <Ts value={delivery.disposition.created_at} />
                            </p>
                        </div>
                    ) : null}
                </div>

                {canManage && (delivery.replayable || delivery.discardable) ? (
                    <div className="flex flex-wrap gap-2">
                        {delivery.replayable ? (
                            <Button type="button" size="sm" onClick={() => onReplay(delivery)}>
                                Replay delivery
                            </Button>
                        ) : null}
                        {delivery.discardable ? (
                            <Button type="button" size="sm" variant="outline" onClick={() => onDiscard(delivery)}>
                                <ProhibitIcon data-icon="inline-start" aria-hidden="true" />
                                Discard with Reason
                            </Button>
                        ) : null}
                    </div>
                ) : null}
            </div>
        </>
    );
}
