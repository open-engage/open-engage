import { Link } from '@inertiajs/react';
import { ArrowClockwiseIcon, DownloadSimpleIcon, ShieldSlashIcon, TrashIcon, XIcon } from '@phosphor-icons/react';

import type { ErrorInfo } from '../../lib/types';
import { Alert, AlertDescription, AlertTitle } from '../ui/alert';
import { Button } from '../ui/button';
import { Sheet, SheetContent, SheetDescription, SheetHeader, SheetTitle } from '../ui/sheet';
import { ErrorState, Ts, asObject } from '../shared';
import { cn } from '../../lib/utils';
import { ProfileTimelineCompact } from './profile-timeline-compact';
import {
    channelEligibility,
    consentLabelForEligibility,
    displayName,
    headingTitle,
    shortIdText,
} from './profile-utils';
import type { ProfileInspectorResponse } from './profile-utils';

interface Props {
    open: boolean;
    onOpenChange: (open: boolean) => void;
    inspectId: string | null;
    inspectLabel: string | null;
    data: ProfileInspectorResponse | null;
    loading: boolean;
    error: ErrorInfo | null;
    includePii: boolean;
    canErase: boolean;
    canManage: boolean;
    canUnmask: boolean;
    onTogglePii: () => void;
    onRefresh: () => void;
    onExportData: () => void;
    onSuppress: () => void;
    onRecordConsent: () => void;
    onErase: () => void;
    onLoadMoreEvents: () => Promise<void>;
    onSwitchProfile: (userId: string) => void;
}

export function ProfileInspector({
    open,
    onOpenChange,
    inspectId,
    inspectLabel,
    data,
    loading,
    error,
    includePii,
    canErase,
    canManage,
    canUnmask,
    onTogglePii,
    onRefresh,
    onExportData,
    onSuppress,
    onRecordConsent,
    onErase,
    onLoadMoreEvents,
    onSwitchProfile,
}: Props) {
    const activeProfile = data?.profile ?? null;
    const activeDevices = data?.active_devices ?? 0;
    const eligibility = activeProfile ? channelEligibility(activeProfile, data?.consents?.data, activeDevices) : [];
    const activeAttrs = activeProfile ? asObject(activeProfile.attributes) : {};
    const identityTypes = activeProfile ? new Set(activeProfile.identifiers.map((id) => id.type)) : new Set<string>();
    const activeConsent = consentLabelForEligibility(eligibility, activeProfile?.suppressed);
    const emailIdentifier = activeProfile?.identifiers?.find((identifier) => identifier.type === 'email');
    const title = activeProfile ? headingTitle(activeProfile) : (inspectLabel ?? 'Profile inspector');
    // The short id belongs under a real name only; an id-title already shows it.
    const titleIsId = activeProfile
        ? displayName(activeProfile.attributes) == null
        : inspectLabel != null && inspectId != null && inspectLabel === shortIdText(inspectId);
    const description = [!titleIsId && inspectId ? shortIdText(inspectId) : null, emailIdentifier?.value ?? null]
        .filter(Boolean)
        .join(' · ');

    return (
        <Sheet open={open} onOpenChange={onOpenChange}>
            <SheetContent
                side="right"
                showCloseButton={false}
                className="flex w-full flex-col gap-0 p-0 data-[side=right]:w-full data-[side=right]:sm:max-w-[720px]"
            >
                <SheetHeader className="shrink-0 border-b border-border bg-card px-5 py-4 text-left">
                    <div className="flex flex-wrap items-start justify-between gap-3">
                        <div className="min-w-0">
                            <div className="flex flex-wrap items-center gap-2">
                                <SheetTitle className="break-all font-heading text-[20px] leading-7 font-semibold">
                                    {title}
                                </SheetTitle>
                                {activeProfile ? (
                                    <span
                                        className={cn(
                                            'rounded-sm px-2 py-1 text-[12px] leading-none',
                                            activeConsent.tone,
                                        )}
                                    >
                                        {activeConsent.label}
                                    </span>
                                ) : null}
                            </div>
                            <SheetDescription className="break-all font-mono text-[12px] text-muted-foreground">
                                {description}
                            </SheetDescription>
                        </div>
                        <div className="flex flex-wrap items-center gap-2">
                            {activeProfile && canErase && inspectId ? (
                                <Button
                                    type="button"
                                    variant="destructive"
                                    size="sm"
                                    className="h-8 bg-destructive-tint text-on-destructive-tint hover:opacity-90"
                                    onClick={onErase}
                                >
                                    <TrashIcon data-icon="inline-start" aria-hidden="true" />
                                    Erase Profile
                                </Button>
                            ) : null}
                            <button
                                type="button"
                                aria-label="Close drawer"
                                onClick={() => onOpenChange(false)}
                                className="inline-flex size-8 items-center justify-center rounded-md border border-border bg-card text-muted-foreground hover:bg-muted hover:text-foreground"
                            >
                                <XIcon className="size-4" aria-hidden="true" />
                            </button>
                        </div>
                    </div>
                    {activeProfile && inspectId ? (
                        <div className="mt-3 flex flex-wrap items-center gap-2">
                            <Button
                                variant="outline"
                                size="sm"
                                className="h-7 text-[12px]"
                                render={<Link href={`/profiles/${inspectId}`} />}
                            >
                                Open full detail
                            </Button>
                            {canUnmask ? (
                                <Button
                                    type="button"
                                    variant="outline"
                                    size="sm"
                                    className="h-7 text-[12px]"
                                    onClick={onTogglePii}
                                >
                                    {includePii ? 'Hide PII' : 'Unmask'}
                                </Button>
                            ) : null}
                            <Button
                                type="button"
                                variant="outline"
                                size="sm"
                                className="h-7 text-[12px]"
                                onClick={onRefresh}
                            >
                                <ArrowClockwiseIcon data-icon="inline-start" aria-hidden="true" />
                                Refresh
                            </Button>
                            {canManage ? (
                                <>
                                    <Button
                                        type="button"
                                        variant="outline"
                                        size="sm"
                                        className="h-7 text-[12px]"
                                        onClick={onExportData}
                                    >
                                        <DownloadSimpleIcon data-icon="inline-start" aria-hidden="true" />
                                        Export data
                                    </Button>
                                    <Button
                                        type="button"
                                        variant="outline"
                                        size="sm"
                                        className="h-7 text-[12px]"
                                        onClick={onSuppress}
                                    >
                                        <ShieldSlashIcon data-icon="inline-start" aria-hidden="true" />
                                        Suppress
                                    </Button>
                                </>
                            ) : null}
                            {canManage && inspectId ? (
                                <Button
                                    type="button"
                                    variant="ghost"
                                    size="sm"
                                    className="h-7 text-[12px]"
                                    onClick={onRecordConsent}
                                >
                                    Record consent
                                </Button>
                            ) : null}
                        </div>
                    ) : null}
                </SheetHeader>
                <div className="min-h-0 flex-1 overflow-y-auto md:grid md:grid-cols-12 md:overflow-hidden">
                    <aside className="flex min-w-0 flex-col gap-4 md:overflow-y-auto border-b border-border bg-surface p-4 md:col-span-4 md:border-r md:border-b-0">
                        {loading ? (
                            <div className="flex flex-col gap-2" role="status" aria-label="Loading profile">
                                <div className="h-4 w-24 animate-pulse rounded-sm bg-muted" />
                                <div className="h-3 w-full animate-pulse rounded-sm bg-muted" />
                                <div className="h-3 w-full animate-pulse rounded-sm bg-muted" />
                            </div>
                        ) : error ? (
                            <ErrorState error={error} />
                        ) : data?.erased ? (
                            <Alert variant="destructive">
                                <AlertTitle>Profile erased</AlertTitle>
                                <AlertDescription>
                                    No identifiers, attributes or events remain for{' '}
                                    <code className="font-mono text-xs">{inspectId}</code>.
                                </AlertDescription>
                            </Alert>
                        ) : activeProfile ? (
                            <>
                                {includePii ? (
                                    <Alert>
                                        <AlertTitle>Unmasked PII visible</AlertTitle>
                                        <AlertDescription>This read was audit-logged.</AlertDescription>
                                    </Alert>
                                ) : null}
                                {activeProfile.merged_into ? (
                                    <Alert>
                                        <AlertTitle>Merged profile</AlertTitle>
                                        <AlertDescription className="flex flex-wrap items-center gap-2">
                                            <span>Merged into {activeProfile.merged_into}.</span>
                                            <Button
                                                type="button"
                                                size="xs"
                                                variant="outline"
                                                onClick={() => onSwitchProfile(activeProfile.merged_into as string)}
                                            >
                                                Inspect surviving profile
                                            </Button>
                                        </AlertDescription>
                                    </Alert>
                                ) : null}
                                <div>
                                    <p className="mb-2 text-[12px] font-medium tracking-wider text-muted-foreground uppercase">
                                        Identity
                                    </p>
                                    <dl className="flex flex-col gap-1 text-[12px]">
                                        <div className="flex justify-between gap-2">
                                            <dt className="text-muted-foreground">Location</dt>
                                            <dd className="truncate text-foreground">
                                                {[activeAttrs.city, activeAttrs.country]
                                                    .filter((value) => typeof value === 'string' && value)
                                                    .join(', ') || 'Not recorded'}
                                            </dd>
                                        </div>
                                        <div className="flex justify-between gap-2">
                                            <dt className="text-muted-foreground">Timezone</dt>
                                            <dd className="truncate text-foreground tabular-nums">
                                                {typeof activeAttrs.timezone === 'string'
                                                    ? activeAttrs.timezone
                                                    : 'Not recorded'}
                                            </dd>
                                        </div>
                                        <div className="flex justify-between gap-2">
                                            <dt className="text-muted-foreground">LTV</dt>
                                            <dd className="text-foreground tabular-nums">
                                                {typeof data?.ltv === 'number'
                                                    ? `$${data.ltv.toLocaleString(undefined, { minimumFractionDigits: 2 })}`
                                                    : typeof activeAttrs.ltv === 'number'
                                                      ? `$${activeAttrs.ltv.toLocaleString(undefined, { minimumFractionDigits: 2 })}`
                                                      : typeof activeAttrs.lifetime_value === 'number'
                                                        ? `$${activeAttrs.lifetime_value.toLocaleString()}`
                                                        : '—'}
                                            </dd>
                                        </div>
                                        <div className="flex justify-between gap-2">
                                            <dt className="text-muted-foreground">Orders</dt>
                                            <dd className="text-foreground tabular-nums">
                                                {typeof data?.orders === 'number'
                                                    ? data.orders.toLocaleString()
                                                    : typeof activeAttrs.orders === 'number'
                                                      ? activeAttrs.orders
                                                      : typeof activeAttrs.order_count === 'number'
                                                        ? activeAttrs.order_count
                                                        : '—'}
                                            </dd>
                                        </div>
                                        <div className="flex justify-between gap-2">
                                            <dt className="text-muted-foreground">Status</dt>
                                            <dd className="text-foreground capitalize">{activeProfile.status}</dd>
                                        </div>
                                    </dl>
                                </div>
                                <div className="border-t border-border pt-4">
                                    <p className="mb-2 text-[12px] font-medium tracking-wider text-muted-foreground uppercase">
                                        Channel Reachability
                                    </p>
                                    <ul className="flex flex-col gap-1 text-[12px]">
                                        {eligibility.map((entry) => (
                                            <li key={entry.channel} className="flex items-center justify-between gap-2">
                                                <span className="capitalize">
                                                    {entry.channel === 'email'
                                                        ? 'Email (SES)'
                                                        : entry.channel === 'push'
                                                          ? 'Push (APNs/FCM)'
                                                          : 'SMS'}
                                                </span>
                                                <span
                                                    className={cn(
                                                        'text-[12px] font-medium',
                                                        entry.tone === 'destructive'
                                                            ? 'text-on-destructive-tint'
                                                            : entry.tone === 'default'
                                                              ? 'text-on-success-tint'
                                                              : 'text-muted-foreground',
                                                    )}
                                                >
                                                    {entry.state}
                                                </span>
                                            </li>
                                        ))}
                                    </ul>
                                    <p className="mt-2 text-[11px] text-muted-foreground">
                                        Derived from recorded consent, suppression and contact identifiers. Tokens are
                                        never shown in the browser.
                                    </p>
                                </div>
                                <div className="border-t border-border pt-4">
                                    <p className="mb-2 text-[12px] font-medium tracking-wider text-muted-foreground uppercase">
                                        Identifiers &amp; traits
                                    </p>
                                    <ul className="flex flex-col gap-1 font-mono text-[11px]">
                                        {(activeProfile.identifiers ?? []).slice(0, 6).map((identifier, index) => (
                                            <li
                                                key={`${identifier.type}-${index}`}
                                                className="flex items-center justify-between gap-2 border border-border px-2 py-1"
                                            >
                                                <span className="shrink-0 text-muted-foreground">
                                                    {identifier.type}
                                                </span>
                                                <span className="truncate" title={identifier.value}>
                                                    {identifier.value}
                                                </span>
                                            </li>
                                        ))}
                                    </ul>
                                    <p className="mt-2 text-[11px] text-muted-foreground">
                                        First seen <Ts value={activeProfile.first_seen_at} /> · last seen{' '}
                                        <Ts value={activeProfile.last_seen_at} />
                                    </p>
                                    {identityTypes.size === 0 ? (
                                        <p className="mt-1 text-[11px] text-muted-foreground">
                                            No identifiers recorded.
                                        </p>
                                    ) : null}
                                    {activeProfile.attributes &&
                                    Object.keys(asObject(activeProfile.attributes)).length > 0 ? (
                                        <details className="mt-2 text-[11px] text-muted-foreground">
                                            <summary className="cursor-pointer select-none">Attributes</summary>
                                            <pre className="mt-1 max-h-40 overflow-auto border border-border p-2 font-mono">
                                                {JSON.stringify(activeProfile.attributes, null, 2)}
                                            </pre>
                                        </details>
                                    ) : null}
                                </div>
                            </>
                        ) : null}
                    </aside>
                    <div className="min-h-0 min-w-0 p-4 md:overflow-y-auto md:col-span-8">
                        {loading && !activeProfile ? (
                            <div className="flex flex-col gap-2" role="status" aria-label="Loading profile timeline">
                                <div className="h-4 w-40 animate-pulse rounded-sm bg-muted" />
                                <div className="h-3 w-full animate-pulse rounded-sm bg-muted" />
                                <div className="h-3 w-5/6 animate-pulse rounded-sm bg-muted" />
                                <div className="h-3 w-4/6 animate-pulse rounded-sm bg-muted" />
                            </div>
                        ) : error && !activeProfile ? (
                            <p className="border border-dashed border-border p-4 text-sm text-muted-foreground">
                                The timeline could not be loaded. Use Refresh to try again.
                            </p>
                        ) : data?.erased ? (
                            <p className="border border-dashed border-border p-4 text-sm text-muted-foreground">
                                This profile was erased, so no timeline remains.
                            </p>
                        ) : activeProfile ? (
                            <ProfileTimelineCompact
                                userId={activeProfile.user_id}
                                events={data?.events}
                                consents={data?.consents}
                                sends={data?.sends}
                                canManage={canManage}
                                onRecordConsent={onRecordConsent}
                                onLoadMoreEvents={onLoadMoreEvents}
                            />
                        ) : (
                            <p className="text-sm text-muted-foreground">Select a profile to inspect its timeline.</p>
                        )}
                    </div>
                </div>
            </SheetContent>
        </Sheet>
    );
}
