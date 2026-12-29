import { Link } from '@inertiajs/react';

import { cn } from '../../lib/utils';
import { channelDetail } from './format';
import type { OverviewChannel } from './types';

export function ChannelPerformance({ channels, range }: { channels: OverviewChannel[]; range: string }) {
    const totalFailed = channels.reduce((sum, channel) => sum + channel.failed, 0);
    return (
        <article className="flex flex-col gap-3 rounded-md border border-border bg-card p-4 lg:col-span-4">
            <header className="flex items-center justify-between gap-2">
                <div>
                    <h2 className="font-heading text-[15px] leading-5 font-semibold text-foreground">
                        Channel Performance
                    </h2>
                    <p className="text-[12px] text-muted-foreground">{range} delivery &amp; engagement by channel</p>
                </div>
                <Link
                    href="/usage?tab=limits"
                    className="shrink-0 text-[12px] font-medium whitespace-nowrap text-on-primary-tint hover:underline"
                >
                    Configure
                </Link>
            </header>
            {channels.length === 0 ? (
                <p className="text-sm text-muted-foreground">No channel sends in this window.</p>
            ) : (
                <div className="flex flex-col divide-y divide-border">
                    {channels.map((channel) => {
                        const rate = channel.sent > 0 ? (channel.delivered / channel.sent) * 100 : null;
                        const tone =
                            channel.failed > 0
                                ? 'bg-warning-tint text-on-warning-tint'
                                : rate == null
                                  ? 'bg-muted text-muted-foreground'
                                  : rate < 99
                                    ? 'bg-info-tint text-on-info-tint'
                                    : 'bg-success-tint text-on-success-tint';
                        const badgeClass = cn(
                            'shrink-0 rounded-sm px-2 py-1 text-[12px] leading-none tabular-nums',
                            tone,
                        );
                        return (
                            <div key={channel.channel} className="flex items-center justify-between gap-2 py-2">
                                <div className="min-w-0">
                                    <p className="text-[13px] font-medium text-foreground">{channel.label}</p>
                                    <p className="text-[12px] text-muted-foreground tabular-nums">
                                        {channelDetail(channel)}
                                    </p>
                                </div>
                                {channel.failed > 0 ? (
                                    <Link
                                        href={channel.review_href}
                                        className={cn(
                                            badgeClass,
                                            'underline-offset-4 hover:underline focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring',
                                        )}
                                        aria-label={`Review all ${channel.label} failures across all dates`}
                                    >
                                        Review
                                    </Link>
                                ) : (
                                    <span className={badgeClass}>{rate != null ? `${rate.toFixed(1)}%` : '—'}</span>
                                )}
                            </div>
                        );
                    })}
                </div>
            )}
            <div className="mt-auto flex flex-wrap items-center justify-between gap-2 border-t border-border pt-2 text-[12px]">
                <span className="text-muted-foreground">Delivery diagnostics</span>
                <Link
                    href="/delivery-logs?status=failures"
                    className="font-medium text-on-primary-tint tabular-nums hover:underline"
                >
                    {totalFailed > 0 ? `${totalFailed.toLocaleString()} in range · ` : ''}View all failures →
                </Link>
            </div>
        </article>
    );
}
