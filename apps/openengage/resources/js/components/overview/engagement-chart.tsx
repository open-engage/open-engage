import * as React from 'react';

import { Link } from '@inertiajs/react';

import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../ui/table';
import { Ts } from '../shared';
import { cn } from '../../lib/utils';
import { axisLabel, compact, niceMax, timeLabel, utcTime } from './format';
import type { OverviewSeriesBucket } from './types';

const RANGES = [
    { value: '1h', label: '1h' },
    { value: '24h', label: '24h' },
    { value: '7d', label: '7d' },
    { value: '30d', label: '30d' },
] as const;

const CHART = {
    left: 40,
    right: 708,
    dataLeft: 48,
    dataRight: 704,
    top: 20,
    bottom: 170,
    height: 220,
    width: 720,
};

export function EngagementChart({
    series,
    range,
    telemetryAvailable,
    windowStart,
    windowEnd,
    previousStart,
}: {
    series: OverviewSeriesBucket[];
    range: string;
    telemetryAvailable: boolean;
    windowStart?: string;
    windowEnd?: string;
    previousStart?: string;
}) {
    const [showDelivered, setShowDelivered] = React.useState(true);
    const [showEngaged, setShowEngaged] = React.useState(true);
    const [activeIndex, setActiveIndex] = React.useState<number | null>(null);
    const svgRef = React.useRef<SVGSVGElement>(null);

    const buckets = series;
    const maxValue = niceMax(Math.max(1, ...buckets.map((bucket) => Math.max(bucket.delivered, bucket.engaged ?? 0))));
    const xFor = (index: number) => {
        if (buckets.length <= 1) return (CHART.dataLeft + CHART.dataRight) / 2;
        return CHART.dataLeft + (index / (buckets.length - 1)) * (CHART.dataRight - CHART.dataLeft);
    };
    const yFor = (value: number) => CHART.bottom - (value / maxValue) * (CHART.bottom - CHART.top);
    const deliveredPath = buckets
        .map(
            (bucket, index) =>
                `${index === 0 ? 'M' : 'L'}${xFor(index).toFixed(1)} ${yFor(bucket.delivered).toFixed(1)}`,
        )
        .join(' ');
    const engagedPath = buckets
        .map(
            (bucket, index) =>
                `${index === 0 ? 'M' : 'L'}${xFor(index).toFixed(1)} ${yFor(bucket.engaged ?? 0).toFixed(1)}`,
        )
        .join(' ');

    const yTicks = [0, 1, 2, 3].map((step) => ({
        step,
        value: Math.round((maxValue / 3) * step),
        y: CHART.bottom - (step / 3) * (CHART.bottom - CHART.top),
    }));

    const xTickIndexes = React.useMemo(() => {
        if (buckets.length === 0) return [];
        if (buckets.length <= 6) return buckets.map((_, index) => index);
        const step = (buckets.length - 1) / 5;
        return Array.from(new Set([0, 1, 2, 3, 4, 5].map((n) => Math.round(n * step))));
    }, [buckets]);

    const selectFromClientX = (clientX: number) => {
        const svg = svgRef.current;
        if (!svg || buckets.length === 0) return;
        const rect = svg.getBoundingClientRect();
        const ratio = Math.min(1, Math.max(0, (clientX - rect.left) / rect.width));
        const chartRatio = Math.min(
            1,
            Math.max(0, (ratio * CHART.width - CHART.dataLeft) / (CHART.dataRight - CHART.dataLeft)),
        );
        setActiveIndex(Math.round(chartRatio * (buckets.length - 1)));
    };

    const active = activeIndex != null ? buckets[activeIndex] : null;
    const single = buckets.length === 1 ? buckets[0] : null;

    return (
        <article className="flex flex-col gap-3 rounded-md border border-border bg-card p-4 lg:col-span-8">
            <header className="flex flex-wrap items-center justify-between gap-2">
                <div>
                    <h2 className="font-heading text-[15px] leading-5 font-semibold text-foreground">
                        Campaign Sends &amp; Engagement
                    </h2>
                    <p className="text-[12px] text-muted-foreground">
                        Outbound messages delivered vs. customer opens &amp; clicks · UTC
                    </p>
                </div>
                <div className="flex flex-wrap items-center gap-3">
                    <div className="flex items-center gap-3 text-[12px]">
                        <button
                            type="button"
                            aria-pressed={showDelivered}
                            onClick={() => setShowDelivered((value) => !value)}
                            className={cn(
                                'inline-flex items-center gap-1 text-[12px] font-medium text-foreground',
                                !showDelivered && 'opacity-40',
                            )}
                        >
                            <span className="inline-block size-2.5 rounded-full bg-[#615FFF]" aria-hidden="true" />
                            Delivered
                        </button>
                        <button
                            type="button"
                            aria-pressed={showEngaged}
                            disabled={!telemetryAvailable}
                            onClick={() => setShowEngaged((value) => !value)}
                            className={cn(
                                'inline-flex items-center gap-1 text-[12px] font-medium text-foreground disabled:cursor-not-allowed disabled:opacity-40',
                                !showEngaged && 'opacity-40',
                            )}
                        >
                            <span className="inline-block size-2.5 rounded-full bg-[#A1A1AA]" aria-hidden="true" />
                            Engaged
                        </button>
                    </div>
                    <div
                        role="tablist"
                        aria-label="Chart time range"
                        className="inline-flex items-center gap-1 rounded-md border border-border bg-muted p-1"
                    >
                        {RANGES.map((entry) => (
                            <Link
                                key={entry.value}
                                href={entry.value === '24h' ? '/' : `/?range=${entry.value}`}
                                role="tab"
                                aria-selected={range === entry.value}
                                preserveScroll
                                className={cn(
                                    'rounded-sm px-2 py-1 text-[12px] leading-none font-medium transition-colors',
                                    range === entry.value
                                        ? 'border border-border bg-card text-foreground'
                                        : 'text-muted-foreground hover:text-foreground',
                                )}
                            >
                                {entry.label}
                            </Link>
                        ))}
                    </div>
                </div>
            </header>

            {!telemetryAvailable ? (
                <p className="border border-dashed border-border p-3 text-xs text-muted-foreground">
                    Open/click telemetry is unavailable for this deployment. Engaged counts are shown as unavailable,
                    not as measured zero.
                </p>
            ) : null}

            <div className="relative h-60 w-full">
                <svg
                    ref={svgRef}
                    className="h-full w-full outline-none focus-visible:ring-2 focus-visible:ring-ring"
                    viewBox={`0 0 ${CHART.width} ${CHART.height}`}
                    role="img"
                    aria-label="Campaign sends and engagement chart, UTC buckets. Use left and right arrow keys to inspect buckets."
                    tabIndex={0}
                    onPointerMove={(event) => selectFromClientX(event.clientX)}
                    onPointerLeave={() => setActiveIndex(null)}
                    onFocus={() => setActiveIndex((current) => current ?? buckets.length - 1)}
                    onBlur={() => setActiveIndex(null)}
                    onKeyDown={(event) => {
                        if (buckets.length === 0) return;
                        if (event.key === 'ArrowRight') {
                            event.preventDefault();
                            setActiveIndex((current) => Math.min(buckets.length - 1, (current ?? -1) + 1));
                        } else if (event.key === 'ArrowLeft') {
                            event.preventDefault();
                            setActiveIndex((current) => Math.max(0, (current ?? buckets.length) - 1));
                        } else if (event.key === 'Home') {
                            event.preventDefault();
                            setActiveIndex(0);
                        } else if (event.key === 'End') {
                            event.preventDefault();
                            setActiveIndex(buckets.length - 1);
                        } else if (event.key === 'Escape') {
                            setActiveIndex(null);
                        }
                    }}
                >
                    <g stroke="currentColor" strokeWidth="1" className="text-border">
                        {yTicks.map((tick) => (
                            <line
                                key={tick.step}
                                x1={CHART.left}
                                y1={tick.y}
                                x2={CHART.right}
                                y2={tick.y}
                                strokeDasharray={tick.step > 0 ? '3 3' : undefined}
                            />
                        ))}
                    </g>
                    <g fill="#9F9FA9" fontFamily="Raleway Variable, sans-serif" fontSize="11" className="tabular-nums">
                        {yTicks
                            .slice()
                            .reverse()
                            .map((tick) => (
                                <text key={tick.step} x={32} y={tick.y + 4} textAnchor="end">
                                    {compact(tick.value)}
                                </text>
                            ))}
                    </g>
                    <g fill="#9F9FA9" fontFamily="Raleway Variable, sans-serif" fontSize="11" className="tabular-nums">
                        {xTickIndexes.map((index, order) => {
                            const bucket = buckets[index];
                            if (!bucket) return null;
                            return (
                                <text
                                    key={bucket.start}
                                    x={xFor(index)}
                                    y={196}
                                    textAnchor={
                                        order === 0 ? 'start' : order === xTickIndexes.length - 1 ? 'end' : 'middle'
                                    }
                                >
                                    {index === buckets.length - 1 ? 'Now' : axisLabel(bucket.start, range)}
                                </text>
                            );
                        })}
                    </g>
                    {showDelivered ? (
                        <path
                            d={deliveredPath}
                            fill="none"
                            stroke="#615FFF"
                            strokeWidth="2"
                            strokeLinecap="round"
                            strokeLinejoin="round"
                        />
                    ) : null}
                    {showEngaged && telemetryAvailable ? (
                        <path
                            d={engagedPath}
                            fill="none"
                            stroke="#A1A1AA"
                            strokeWidth="2"
                            strokeLinecap="round"
                            strokeLinejoin="round"
                        />
                    ) : null}
                    {single && activeIndex == null ? (
                        <>
                            {showDelivered ? (
                                <circle
                                    cx={xFor(0)}
                                    cy={yFor(single.delivered)}
                                    r="4"
                                    fill="#615FFF"
                                    stroke="#18181B"
                                    strokeWidth="1.5"
                                />
                            ) : null}
                            {showEngaged && telemetryAvailable ? (
                                <circle
                                    cx={xFor(0)}
                                    cy={yFor(single.engaged ?? 0)}
                                    r="4"
                                    fill="#A1A1AA"
                                    stroke="#18181B"
                                    strokeWidth="1.5"
                                />
                            ) : null}
                        </>
                    ) : null}
                    {active && activeIndex != null ? (
                        <>
                            <line
                                x1={xFor(activeIndex)}
                                y1={CHART.top}
                                x2={xFor(activeIndex)}
                                y2={CHART.bottom}
                                stroke="#9F9FA9"
                                strokeWidth="1"
                                strokeDasharray="2 2"
                            />
                            {showDelivered ? (
                                <circle
                                    cx={xFor(activeIndex)}
                                    cy={yFor(active.delivered)}
                                    r="4"
                                    fill="#615FFF"
                                    stroke="#18181B"
                                    strokeWidth="1.5"
                                />
                            ) : null}
                            {showEngaged && telemetryAvailable ? (
                                <circle
                                    cx={xFor(activeIndex)}
                                    cy={yFor(active.engaged ?? 0)}
                                    r="4"
                                    fill="#A1A1AA"
                                    stroke="#18181B"
                                    strokeWidth="1.5"
                                />
                            ) : null}
                        </>
                    ) : null}
                </svg>
                {buckets.length === 0 ? (
                    <div
                        role="status"
                        className="pointer-events-none absolute inset-0 flex items-center justify-center"
                    >
                        <p className="border border-dashed border-border bg-card px-3 py-2 text-[12px] text-muted-foreground">
                            No delivered messages in this window.
                        </p>
                    </div>
                ) : null}
                {active && activeIndex != null ? (
                    <div
                        role="status"
                        aria-live="polite"
                        className="pointer-events-none absolute top-2 rounded-sm border border-border bg-card p-2 shadow-md"
                        style={{
                            left: `clamp(0%, calc(${Math.min(85, Math.max(4, (activeIndex / Math.max(1, buckets.length - 1)) * 100))}% - 48px), 75%)`,
                        }}
                    >
                        <p className="text-[12px] font-medium text-muted-foreground tabular-nums">
                            {utcTime(active.start)}
                        </p>
                        <p className="text-[12px] text-foreground tabular-nums">
                            Delivered: <span className="font-medium">{active.delivered.toLocaleString()}</span>
                        </p>
                        <p className="text-[12px] text-foreground tabular-nums">
                            Engaged:{' '}
                            <span className="font-medium">
                                {active.engaged != null ? active.engaged.toLocaleString() : 'Unavailable'}
                            </span>
                        </p>
                    </div>
                ) : null}
            </div>

            <details className="text-[12px] text-muted-foreground">
                <summary className="cursor-pointer select-none font-medium text-foreground">
                    View data table ({buckets.length} UTC buckets)
                </summary>
                <p className="mt-1 tabular-nums">
                    Window {range.toUpperCase()} · UTC half-open [
                    {windowStart ? `${windowStart} UTC` : timeLabel(buckets[0]?.start ?? range)},{' '}
                    {windowEnd ? `${windowEnd} UTC` : 'now'})
                    {previousStart && windowStart
                        ? ` · previous window [${previousStart} UTC, ${windowStart} UTC) for signed deltas`
                        : ''}
                </p>
                <div className="mt-2 max-h-64 overflow-auto border border-border">
                    <Table>
                        <caption className="sr-only">Delivered and engaged time series table equivalent</caption>
                        <TableHeader>
                            <TableRow>
                                <TableHead scope="col">Bucket (UTC)</TableHead>
                                <TableHead scope="col" className="text-right">
                                    Delivered
                                </TableHead>
                                <TableHead scope="col" className="text-right">
                                    Engaged
                                </TableHead>
                            </TableRow>
                        </TableHeader>
                        <TableBody>
                            {buckets.map((bucket) => (
                                <TableRow key={bucket.start}>
                                    <TableCell>
                                        <Ts value={bucket.start} />
                                    </TableCell>
                                    <TableCell className="text-right tabular-nums">
                                        {bucket.delivered.toLocaleString()}
                                    </TableCell>
                                    <TableCell className="text-right tabular-nums">
                                        {bucket.engaged != null ? (
                                            bucket.engaged.toLocaleString()
                                        ) : (
                                            <span className="text-muted-foreground">Unavailable</span>
                                        )}
                                    </TableCell>
                                </TableRow>
                            ))}
                        </TableBody>
                    </Table>
                </div>
            </details>
        </article>
    );
}
