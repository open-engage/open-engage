import * as React from 'react';

import { Link, usePage } from '@inertiajs/react';
import { CheckIcon, CopyIcon, InfoIcon, WarningCircleIcon } from '@phosphor-icons/react';

import { cn } from '../lib/utils';
import { toast } from '../lib/toast';
import type { ErrorInfo } from '../lib/types';
import { Alert, AlertDescription, AlertTitle } from './ui/alert';
import { Badge } from './ui/badge';
import { Button } from './ui/button';
import { Card, CardContent } from './ui/card';
import { Empty, EmptyDescription, EmptyHeader, EmptyMedia, EmptyTitle } from './ui/empty';

export function PageHeader({
    title,
    description,
    children,
}: {
    title: string;
    description?: string;
    children?: React.ReactNode;
}) {
    return (
        <div className="mb-4 flex flex-wrap items-center justify-between gap-x-4 gap-y-3">
            <div className="min-w-0 max-w-3xl">
                <h1
                    id="page-heading"
                    tabIndex={-1}
                    className="font-heading text-[24px] leading-8 font-semibold tracking-[-0.4px] outline-none"
                >
                    {title}
                </h1>
                {description ? <p className="mt-1 text-[13px] leading-5 text-muted-foreground">{description}</p> : null}
            </div>
            {children ? <div className="flex flex-wrap items-center gap-2">{children}</div> : null}
        </div>
    );
}

export function StatCard({
    label,
    value,
    hint,
    icon: Icon,
    href,
}: {
    label: string;
    value: React.ReactNode;
    hint?: React.ReactNode;
    icon?: React.ComponentType<{ className?: string }>;
    href?: string;
}) {
    const body = (
        <Card size="sm" className={cn('h-full', href && 'transition-colors hover:bg-muted/30')}>
            <CardContent className="flex items-start justify-between gap-3">
                <div className="flex min-w-0 flex-col gap-1">
                    <p className="text-xs font-semibold tracking-wide text-muted-foreground uppercase">{label}</p>
                    <p className="font-heading text-2xl font-semibold tabular-nums">{value}</p>
                    {hint ? <p className="text-xs text-muted-foreground">{hint}</p> : null}
                </div>
                {Icon ? (
                    <span
                        aria-hidden="true"
                        className="flex size-9 shrink-0 items-center justify-center bg-muted text-muted-foreground"
                    >
                        <Icon className="size-4" />
                    </span>
                ) : null}
            </CardContent>
        </Card>
    );
    if (href) {
        return (
            <Link href={href} className="block outline-none focus-visible:ring-2 focus-visible:ring-ring">
                {body}
            </Link>
        );
    }
    return body;
}

export function FilterPanel({ children }: { children: React.ReactNode }) {
    return <div className="mb-4 flex flex-wrap items-end gap-2 border border-border bg-card p-3">{children}</div>;
}

export function Ts({ value }: { value?: string | null }) {
    if (!value) {
        return <span className="text-muted-foreground">—</span>;
    }
    return (
        <time dateTime={value} title={value} className="whitespace-nowrap">
            {value}
        </time>
    );
}

const STATUS_VARIANTS: Record<string, 'default' | 'secondary' | 'destructive' | 'outline'> = {
    active: 'default',
    published: 'default',
    ready: 'default',
    completed: 'default',
    delivered: 'default',
    granted: 'default',
    ok: 'default',
    accepted: 'default',
    opened: 'default',
    clicked: 'default',
    merged: 'default',
    failed: 'destructive',
    dead: 'destructive',
    error: 'destructive',
    bounced: 'destructive',
    erased: 'destructive',
    denied: 'destructive',
    revoked: 'destructive',
    suppressed: 'destructive',
    quarantined: 'destructive',
    cancelled: 'secondary',
    draft: 'secondary',
    pending: 'secondary',
    queued: 'secondary',
    paused: 'secondary',
    archived: 'secondary',
    disabled: 'secondary',
    expired: 'destructive',
    applied: 'default',
    reverted: 'secondary',
    open: 'secondary',
    skipped: 'secondary',
    exited: 'secondary',
    running: 'outline',
    delivering: 'outline',
    sending: 'outline',
    processing: 'outline',
    waiting: 'outline',
    reconciled: 'default',
    paused_review: 'outline',
    in_progress: 'outline',
};

export function StatusBadge({ value }: { value?: string | null }) {
    if (!value) {
        return <span className="text-muted-foreground">—</span>;
    }
    const variant = STATUS_VARIANTS[value] ?? 'secondary';
    const tones = {
        default: 'bg-success-tint text-on-success-tint',
        destructive: 'bg-destructive-tint text-on-destructive-tint',
        secondary: 'bg-muted text-muted-foreground',
        outline: 'bg-info-tint text-on-info-tint',
    };
    return (
        <Badge
            variant={variant}
            className={cn(
                'px-2 py-0.5',
                value === 'paused' || value === 'paused_review'
                    ? 'bg-warning-tint text-on-warning-tint'
                    : tones[variant],
            )}
        >
            {value.replaceAll('_', ' ')}
        </Badge>
    );
}

export function EmptyState({ title, message }: { title: string; message: React.ReactNode }) {
    return (
        <Empty className="border border-dashed">
            <EmptyHeader>
                <EmptyMedia variant="icon">
                    <InfoIcon />
                </EmptyMedia>
                <EmptyTitle>{title}</EmptyTitle>
                <EmptyDescription>{message}</EmptyDescription>
            </EmptyHeader>
        </Empty>
    );
}

export function ErrorState({ error }: { error: ErrorInfo }) {
    return (
        <Alert variant="destructive">
            <WarningCircleIcon aria-hidden="true" />
            <AlertTitle>
                {error.title ?? 'Request failed'}
                {error.status ? ` (${error.status})` : ''}
            </AlertTitle>
            <AlertDescription>
                <p>{error.detail ?? 'The server returned an error.'}</p>
                {error.code ? (
                    <p className="mt-1">
                        Code: <code className="font-mono text-xs">{error.code}</code>
                        {error.request_id ? (
                            <>
                                {' '}
                                · Request: <code className="font-mono text-xs">{error.request_id}</code>
                            </>
                        ) : null}
                    </p>
                ) : null}
                {error.status === 404 ? <p className="mt-2">This resource does not exist.</p> : null}
                {error.status === 410 ? <p className="mt-2">This resource is gone.</p> : null}
            </AlertDescription>
        </Alert>
    );
}

export function JsonView({ value, label = 'Details (JSON)' }: { value: unknown; label?: string }) {
    if (value === null || value === undefined) {
        return <span className="text-muted-foreground">—</span>;
    }
    return (
        <details>
            <summary className="cursor-pointer text-sm text-primary underline-offset-4 hover:underline">
                {label}
            </summary>
            <pre className="mt-2 max-h-96 overflow-auto border bg-muted/50 p-3 text-xs">
                {JSON.stringify(value, null, 2)}
            </pre>
        </details>
    );
}

/** Copy a value to the clipboard with toast feedback. */
export function CopyButton({
    value,
    label = 'Copy',
    className,
}: {
    value: string;
    label?: string;
    className?: string;
}) {
    const [copied, setCopied] = React.useState(false);
    const copy = async () => {
        try {
            await navigator.clipboard.writeText(value);
            setCopied(true);
            toast.success('Copied to clipboard.');
            window.setTimeout(() => setCopied(false), 1500);
        } catch {
            toast.error('Could not copy to clipboard.');
        }
    };
    return (
        <Button type="button" variant="ghost" size="sm" onClick={() => void copy()} className={className}>
            {copied ? (
                <CheckIcon data-icon="inline-start" aria-hidden="true" />
            ) : (
                <CopyIcon data-icon="inline-start" aria-hidden="true" />
            )}
            {label}
        </Button>
    );
}

export function ShortId({ value, href }: { value?: string | null; href?: string }) {
    if (!value) {
        return <span className="text-muted-foreground">—</span>;
    }
    const text = value.length > 18 ? `${value.slice(0, 8)}…${value.slice(-4)}` : value;
    if (href) {
        return (
            <Link href={href} title={value} className="font-mono text-xs underline-offset-4 hover:underline">
                {text}
            </Link>
        );
    }
    return (
        <span title={value} className="font-mono text-xs">
            {text}
        </span>
    );
}

/** Cursor pagination: replace the `cursor` query param, keep the filters. */
export function NextPage({ nextCursor, label = 'Next page' }: { nextCursor?: string | null; label?: string }) {
    const page = usePage();
    if (!nextCursor) {
        return null;
    }
    const url = new URL(page.url, 'http://localhost');
    url.searchParams.set('cursor', nextCursor);
    const href = `${url.pathname}?${url.searchParams.toString()}`;
    return (
        <div className="mt-4 flex justify-end">
            <Button variant="outline" render={<Link href={href} preserveScroll />}>
                {label}
            </Button>
        </div>
    );
}

export function DefinitionList({ items }: { items: Array<[string, React.ReactNode]> }) {
    return (
        <dl className="grid grid-cols-1 gap-x-6 gap-y-2 text-sm sm:grid-cols-2">
            {items.map(([term, value]) => (
                <div key={term} className="flex flex-col">
                    <dt className="text-muted-foreground">{term}</dt>
                    <dd className={cn('font-medium')}>{value ?? '—'}</dd>
                </div>
            ))}
        </dl>
    );
}

export function asArray<T>(value: unknown): T[] {
    return Array.isArray(value) ? (value as T[]) : [];
}

export function asObject(value: unknown): Record<string, unknown> {
    return value !== null && typeof value === 'object' && !Array.isArray(value)
        ? (value as Record<string, unknown>)
        : {};
}

export function str(value: unknown): string | null {
    return typeof value === 'string' && value.length > 0 ? value : null;
}
