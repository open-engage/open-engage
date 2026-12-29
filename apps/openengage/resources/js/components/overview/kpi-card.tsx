import * as React from 'react';

import { cn } from '../../lib/utils';

export function Sparkline({ values, tone = 'primary' }: { values: number[]; tone?: 'primary' | 'muted' | 'success' }) {
    const series = values.length > 1 ? values : [values[0] ?? 0, values[0] ?? 0];
    const max = Math.max(1, ...series);
    const min = Math.min(...series);
    const span = Math.max(1, max - min);
    const points = series.map((value, index) => {
        const x = 2 + (index / Math.max(1, series.length - 1)) * 76;
        const y = 28 - ((value - min) / span) * 24;
        return `${x.toFixed(1)} ${y.toFixed(1)}`;
    });
    return (
        <svg className="h-8 w-16 shrink-0" viewBox="0 0 80 32" fill="none" aria-hidden="true">
            <path
                d={`M${points.join(' L')}`}
                stroke="currentColor"
                strokeWidth="1.5"
                strokeLinecap="round"
                strokeLinejoin="round"
                className={
                    tone === 'success'
                        ? 'text-success'
                        : tone === 'muted'
                          ? 'text-muted-foreground'
                          : 'text-on-primary-tint'
                }
            />
        </svg>
    );
}

export function KpiCard({
    label,
    value,
    badge,
    supporting,
    spark,
    tone,
}: {
    label: string;
    value: React.ReactNode;
    badge: { label: string; positive: boolean | null };
    supporting: React.ReactNode;
    spark: number[];
    tone?: 'primary' | 'muted' | 'success';
}) {
    return (
        <article className="flex flex-col gap-2 rounded-md border border-border bg-card p-4 text-card-foreground">
            <header className="flex items-center justify-between gap-2">
                <h2 className="text-[12px] font-medium text-muted-foreground">{label}</h2>
                <span
                    className={cn(
                        'rounded-sm px-2 py-1 text-[12px] leading-none tabular-nums',
                        badge.positive === true
                            ? 'bg-success-tint text-on-success-tint'
                            : badge.positive === false
                              ? 'bg-warning-tint text-on-warning-tint'
                              : 'bg-muted text-muted-foreground',
                    )}
                >
                    {badge.label}
                </span>
            </header>
            <div className="mt-auto flex items-end justify-between gap-2">
                <div className="min-w-0">
                    <p className="truncate font-heading text-[24px] leading-8 font-semibold text-foreground tabular-nums">
                        {value}
                    </p>
                    <p className="text-[12px] text-muted-foreground tabular-nums">{supporting}</p>
                </div>
                <Sparkline values={spark} tone={tone} />
            </div>
        </article>
    );
}
