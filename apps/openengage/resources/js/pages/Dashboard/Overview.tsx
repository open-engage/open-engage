import { Head, Link } from '@inertiajs/react';
import { PlusIcon, UploadSimpleIcon } from '@phosphor-icons/react';

import DashboardLayout from '../../layouts/DashboardLayout';
import { usePermissions } from '../../lib/session';
import type { AuditRow, ErrorInfo, Journey, PageList, SessionInfo, Usage } from '../../lib/types';
import { Button } from '../../components/ui/button';
import { ActiveJourneys } from '../../components/overview/active-journeys';
import { ActivityFeed } from '../../components/overview/activity-feed';
import { ChannelPerformance } from '../../components/overview/channel-performance';
import { Diagnostics } from '../../components/overview/diagnostics';
import { EngagementChart } from '../../components/overview/engagement-chart';
import { activeJourneyKpi, deltaBadge, pickSeries, signed } from '../../components/overview/format';
import { KpiCard } from '../../components/overview/kpi-card';
import { SetupGuide } from '../../components/overview/setup-guide';
import type { SetupProgress } from '../../components/overview/setup';
import type { OverviewMetrics } from '../../components/overview/types';
import { ErrorState, PageHeader } from '../../components/shared';

interface Props {
    setup?: SetupProgress | null;
    health: { status: string; checks: Record<string, string> };
    usage: Pick<Usage, 'counters'>;
    counts: { segments: number; journeys: number; destinations: number };
    journeys?: Array<Journey & { active_runs?: number }>;
    journeys_unavailable?: boolean;
    sends_by_status?: Record<string, number>;
    outbound_by_status?: Record<string, number>;
    audit: PageList<AuditRow>;
    limits: Record<string, unknown> | null;
    metrics?: OverviewMetrics;
    error?: ErrorInfo;
    session?: SessionInfo;
}

export default function Overview({
    setup = null,
    health,
    usage,
    counts,
    journeys = [],
    journeys_unavailable = false,
    sends_by_status = {},
    outbound_by_status = {},
    audit,
    limits,
    metrics,
    error,
}: Props) {
    const { canManage, canImport } = usePermissions();
    const registryVersion = typeof limits?.version === 'string' ? limits.version : null;
    const range = metrics?.range ?? '24h';
    const conversionsUnavailable = !metrics || metrics.journeys_unavailable || metrics.conversion_rate == null;
    const conversionsZeroDenominator = metrics?.entered_current === 0;
    const series = metrics?.series ?? [];
    const deliveredSpark = series.map((bucket) => bucket.delivered);
    const engagedSpark = series.map((bucket) => bucket.engaged ?? 0);
    const journeyStatusById = new Map(journeys.map((journey) => [journey.journey_id, journey.status]));
    const journeyKpi = metrics
        ? activeJourneyKpi({
              activeJourneys: metrics.active_journeys,
              pausedJourneys: metrics.paused_journeys ?? null,
              enteredCurrent: metrics.entered_current,
              unavailable: metrics.journeys_unavailable,
              range,
          })
        : null;
    const engagementRate =
        metrics && metrics.messages_sent > 0 && metrics.telemetry_available
            ? engagedSpark.reduce((sum, value) => sum + value, 0) / metrics.messages_sent
            : null;

    return (
        <DashboardLayout>
            <Head title="Overview" />
            <PageHeader
                title="Campaign & Engagement Overview"
                description="Audience growth, active journey conversions, and channel engagement across your workspace."
            >
                {canImport ? (
                    <Button
                        variant="outline"
                        size="sm"
                        render={<Link href="/imports?create=1" />}
                        title="Import profiles"
                    >
                        <UploadSimpleIcon data-icon="inline-start" aria-hidden="true" />
                        Import Profiles
                    </Button>
                ) : null}
                {canManage ? (
                    <Button size="sm" render={<Link href="/journeys?create=1" />} title="Create a new journey">
                        <PlusIcon data-icon="inline-start" aria-hidden="true" />
                        New Journey
                    </Button>
                ) : (
                    <span
                        className="inline-flex h-8 cursor-not-allowed items-center gap-2 rounded-md bg-primary px-3 text-[13px] font-medium text-primary-foreground opacity-50 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                        title="Requires authoring access (Admin or Growth role to create journeys)."
                        aria-describedby="new-journey-disabled-reason"
                        aria-disabled="true"
                        tabIndex={0}
                    >
                        <PlusIcon className="size-4" aria-hidden="true" />
                        New Journey
                    </span>
                )}
            </PageHeader>
            {!canManage ? (
                <p id="new-journey-disabled-reason" className="mb-4 text-xs text-muted-foreground">
                    Creating journeys requires authoring access (Admin or Growth role); ask an owner if you need it.
                </p>
            ) : null}

            {error ? <ErrorState error={error} /> : null}

            <SetupGuide progress={setup} ready={health.status === 'ready'} />

            {metrics ? (
                <>
                    <section
                        aria-label="Key metrics"
                        className="mb-4 grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-4"
                    >
                        <KpiCard
                            label="Total Profiles"
                            value={metrics.total_profiles.toLocaleString()}
                            badge={deltaBadge(metrics.new_profiles, metrics.previous_new_profiles)}
                            supporting={`${signed(metrics.new_profiles)} in last ${range}`}
                            spark={pickSeries(metrics.profile_series)}
                        />
                        <KpiCard
                            label={`Messages Sent (${metrics.range})`}
                            value={metrics.messages_sent.toLocaleString()}
                            badge={deltaBadge(metrics.messages_sent, metrics.previous_messages_sent)}
                            supporting={
                                engagementRate != null
                                    ? `${(engagementRate * 100).toFixed(1)}% engagement rate`
                                    : 'engagement telemetry unavailable'
                            }
                            spark={deliveredSpark}
                        />
                        <KpiCard
                            label="Active Journeys"
                            value={
                                metrics.active_journeys != null ? (
                                    metrics.active_journeys.toLocaleString()
                                ) : (
                                    <span className="text-base text-muted-foreground">Unavailable</span>
                                )
                            }
                            badge={journeyKpi?.badge ?? { label: 'Unavailable', positive: null }}
                            supporting={journeyKpi?.supporting ?? 'Journey reads unavailable'}
                            spark={pickSeries(metrics.journey_entered_series)}
                            tone="muted"
                        />
                        <KpiCard
                            label={`Conversions (${metrics.range})`}
                            value={
                                conversionsUnavailable ? (
                                    <span className="text-base text-muted-foreground">Unavailable</span>
                                ) : (
                                    (metrics.conversions_current ?? 0).toLocaleString()
                                )
                            }
                            badge={
                                metrics.conversion_rate_delta != null
                                    ? {
                                          label: `${metrics.conversion_rate_delta >= 0 ? '+' : ''}${(metrics.conversion_rate_delta * 100).toFixed(1)}%`,
                                          positive: metrics.conversion_rate_delta > 0,
                                      }
                                    : { label: '—', positive: null }
                            }
                            supporting={
                                conversionsUnavailable
                                    ? metrics.journeys_unavailable
                                        ? 'Journey reads unavailable'
                                        : conversionsZeroDenominator
                                          ? 'No entered runs (not 0%)'
                                          : 'Conversion data unavailable'
                                    : `${((metrics.conversion_rate as number) * 100).toFixed(2)}% conv. rate`
                            }
                            spark={pickSeries(metrics.conversion_series)}
                            tone="success"
                        />
                    </section>

                    <section className="grid grid-cols-1 gap-4 lg:grid-cols-12">
                        <EngagementChart
                            series={metrics.series}
                            range={range}
                            telemetryAvailable={metrics.telemetry_available}
                            windowStart={metrics.start}
                            windowEnd={metrics.end}
                            previousStart={metrics.previous_start}
                        />
                        <ChannelPerformance channels={metrics.channels} range={range} />
                    </section>

                    <section className="mt-4 grid grid-cols-1 gap-4 lg:grid-cols-12">
                        <ActiveJourneys
                            journeys={metrics.top_journeys}
                            statusById={journeyStatusById}
                            unavailable={metrics.journeys_unavailable}
                            range={range}
                        />
                        <ActivityFeed audit={audit} />
                    </section>
                </>
            ) : (
                <div className="rounded-md border border-border bg-card p-4 text-sm text-muted-foreground">
                    Metrics are not available for this session.
                </div>
            )}

            <Diagnostics
                healthStatus={health.status}
                healthChecks={health.checks}
                counts={counts}
                sendsByStatus={sends_by_status}
                outboundByStatus={outbound_by_status}
                counters={usage.counters}
                registryVersion={registryVersion}
                journeysUnavailable={journeys_unavailable}
            />
        </DashboardLayout>
    );
}
