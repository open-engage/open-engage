import * as React from 'react';

import { MagnifyingGlassIcon, XIcon } from '@phosphor-icons/react';

import { Button } from '../ui/button';
import { Input } from '../ui/input';
import { Label } from '../ui/label';
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '../ui/select';
import type { ProfileFilters } from './profile-utils';

interface Props {
    filters: ProfileFilters;
    hasFilters: boolean;
    consentPresetValue: string;
    onConsentPresetChange: (value: string) => void;
    advancedOpen: boolean;
    onToggleAdvanced: () => void;
    onSubmit: (event: React.FormEvent<HTMLFormElement>) => void;
    onRemoveAttribute: (index: number) => void;
    onClearPreset: () => void;
    onClearChannel: () => void;
    onClearStatus: () => void;
    onClearConsentStatus: () => void;
    onResetAll: () => void;
}

function FilterChip({ label, onRemove }: { label: string; onRemove: () => void }) {
    return (
        <span className="inline-flex h-7 max-w-full items-center gap-1 rounded-sm bg-primary-tint px-2 text-[12px] text-on-primary-tint">
            <span className="truncate">{label}</span>
            <button
                type="button"
                aria-label={`Remove filter ${label}`}
                onClick={onRemove}
                className="shrink-0 hover:opacity-75"
            >
                <XIcon className="size-3.5" aria-hidden="true" />
            </button>
        </span>
    );
}

export function ProfileFiltersForm({
    filters,
    hasFilters,
    consentPresetValue,
    onConsentPresetChange,
    advancedOpen,
    onToggleAdvanced,
    onSubmit,
    onRemoveAttribute,
    onClearPreset,
    onClearChannel,
    onClearStatus,
    onClearConsentStatus,
    onResetAll,
}: Props) {
    return (
        <form
            method="get"
            action="/profiles"
            onSubmit={onSubmit}
            className="mb-4 flex flex-col gap-3 rounded-md border border-border bg-card p-3"
        >
            <div className="flex flex-wrap items-center gap-2">
                <div className="relative w-full min-w-0 sm:w-72 sm:shrink-0">
                    <MagnifyingGlassIcon
                        className="absolute top-2 left-2 size-4 text-muted-foreground"
                        aria-hidden="true"
                    />
                    <Input
                        key={`q:${filters.q ?? ''}`}
                        id="profiles-q"
                        name="q"
                        defaultValue={filters.q ?? ''}
                        placeholder="Search email, usr_id, or phone..."
                        aria-label="Search profiles"
                        className="h-8 w-full border-border bg-surface pr-3 pl-8 text-[13px]"
                    />
                </div>
                <Select id="profiles-consent" name="consent_preset" value={consentPresetValue} onValueChange={(value) => onConsentPresetChange(value ?? '')}
                    items={{
                        "all": "Consent: All States",
                        "opted-in": "Opted In (Email + Push)",
                        "email-only": "Email Only",
                        "suppressed": "Suppressed / Unsubscribed",
                    }}>
                    <SelectTrigger aria-label="Consent state" className="h-8 w-full rounded-sm border border-border bg-card text-[13px] sm:w-56">
                        <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                        <SelectItem value="all">Consent: All States</SelectItem>
                        <SelectItem value="opted-in">Opted In (Email + Push)</SelectItem>
                        <SelectItem value="email-only">Email Only</SelectItem>
                        <SelectItem value="suppressed">Suppressed / Unsubscribed</SelectItem>
                    </SelectContent>
                </Select>
                <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    className="h-8 shrink-0 border-border bg-card"
                    onClick={onToggleAdvanced}
                    aria-expanded={advancedOpen}
                >
                    Attribute Filters
                </Button>
                <Button type="submit" size="sm" className="h-8 shrink-0">
                    Apply
                </Button>
                {hasFilters ? (
                    <Button type="button" variant="ghost" size="sm" className="h-8 shrink-0" onClick={onResetAll}>
                        Clear
                    </Button>
                ) : null}
                {(filters.attributes ?? []).map((chip, index) => (
                    <FilterChip
                        key={`${chip.key}=${chip.value}`}
                        label={`${chip.key} = ${chip.value}`}
                        onRemove={() => onRemoveAttribute(index)}
                    />
                ))}
                {filters.consent_preset && filters.consent_preset !== 'all' ? (
                    <FilterChip label={`consent preset = ${filters.consent_preset}`} onRemove={onClearPreset} />
                ) : null}
                {filters.status ? <FilterChip label={`status = ${filters.status}`} onRemove={onClearStatus} /> : null}
                {filters.consent_channel ? (
                    <FilterChip label={`channel = ${filters.consent_channel}`} onRemove={onClearChannel} />
                ) : null}
                {filters.consent_status ? (
                    <FilterChip label={`consent = ${filters.consent_status}`} onRemove={onClearConsentStatus} />
                ) : null}
            </div>
            {advancedOpen ? (
                <div className="flex flex-wrap items-end gap-3 border-t border-border pt-3">
                    <div className="flex w-full flex-col gap-1 sm:w-auto">
                        <Label htmlFor="profiles-status" className="text-[12px]">
                            Status
                        </Label>
                        <Select id="profiles-status" name="status" defaultValue={filters.status ?? ''}
                            items={{
                                "": "All",
                                "active": "active",
                                "merged": "merged",
                                "erased": "erased",
                            }}>
                            <SelectTrigger className="h-8 w-full sm:w-32">
                                <SelectValue />
                            </SelectTrigger>
                            <SelectContent>
                                <SelectItem value="">All</SelectItem>
                                <SelectItem value="active">active</SelectItem>
                                <SelectItem value="merged">merged</SelectItem>
                                <SelectItem value="erased">erased</SelectItem>
                            </SelectContent>
                        </Select>
                    </div>
                    <div className="flex w-full flex-col gap-1 sm:w-auto">
                        <Label htmlFor="profiles-consent-channel" className="text-[12px]">
                            Consent channel
                        </Label>
                        <Select id="profiles-consent-channel" name="consent_channel" defaultValue={filters.consent_channel ?? ''} disabled={consentPresetValue !== 'all'}
                            items={{
                                "": "Any",
                                "email": "email",
                                "push": "push",
                                "sms": "sms",
                                "webhook": "webhook",
                            }}>
                            <SelectTrigger aria-describedby="profiles-consent-channel-note" className="h-8 w-full sm:w-32">
                                <SelectValue />
                            </SelectTrigger>
                            <SelectContent>
                                <SelectItem value="">Any</SelectItem>
                                <SelectItem value="email">email</SelectItem>
                                <SelectItem value="push">push</SelectItem>
                                <SelectItem value="sms">sms</SelectItem>
                                <SelectItem value="webhook">webhook</SelectItem>
                            </SelectContent>
                        </Select>
                        {consentPresetValue !== 'all' ? (
                            <p id="profiles-consent-channel-note" className="text-[11px] text-muted-foreground">
                                Preset active — clear it to filter by channel.
                            </p>
                        ) : null}
                    </div>
                    <div className="flex w-full flex-col gap-1 sm:w-auto">
                        <Label htmlFor="profiles-consent-purpose" className="text-[12px]">
                            Consent purpose
                        </Label>
                        <Input
                            id="profiles-consent-purpose"
                            name="consent_purpose"
                            defaultValue={filters.consent_purpose ?? ''}
                            placeholder="marketing"
                            className="h-8 w-full sm:w-36"
                        />
                    </div>
                    <div className="flex w-full flex-col gap-1 sm:w-auto">
                        <Label htmlFor="profiles-consent-status" className="text-[12px]">
                            Consent state
                        </Label>
                        <Select id="profiles-consent-status" name="consent_status" defaultValue={filters.consent_status ?? ''} disabled={consentPresetValue !== 'all'}
                            items={{
                                "": "Any",
                                "granted": "granted",
                                "denied": "denied",
                                "revoked": "revoked",
                            }}>
                            <SelectTrigger className="h-8 w-full sm:w-32">
                                <SelectValue />
                            </SelectTrigger>
                            <SelectContent>
                                <SelectItem value="">Any</SelectItem>
                                <SelectItem value="granted">granted</SelectItem>
                                <SelectItem value="denied">denied</SelectItem>
                                <SelectItem value="revoked">revoked</SelectItem>
                            </SelectContent>
                        </Select>
                    </div>
                    <div className="flex w-full flex-col gap-1 sm:w-auto">
                        <Label htmlFor="profiles-attr" className="text-[12px]">
                            Attribute chip
                        </Label>
                        <Input
                            id="profiles-attr"
                            name="attr"
                            placeholder="plan=Enterprise"
                            className="h-8 w-full font-mono text-xs sm:w-44"
                        />
                    </div>
                </div>
            ) : null}
        </form>
    );
}
