import type { Consent, PageList, Profile, ProfileDirectoryRow, ProfileEvent, SendRecord } from '../../lib/types';

export interface ProfileFilters {
    q?: string | null;
    status?: string | null;
    consent_channel?: string | null;
    consent_purpose?: string | null;
    consent_status?: string | null;
    consent_preset?: string | null;
    attributes?: AttributeChip[];
}

export interface AttributeChip {
    key: string;
    value: string;
}

export interface ProfileInspectorResponse {
    profile: Profile | null;
    erased?: boolean;
    user_id?: string;
    events?: PageList<ProfileEvent> & { total?: number; has_more?: boolean };
    consents?: PageList<Consent> & { history?: boolean; has_more?: boolean };
    sends?: PageList<SendRecord> & { has_more?: boolean };
    active_devices?: number;
    orders?: number;
    ltv?: number;
    include_pii?: boolean;
}

export const CONSENT_CHANNELS = ['email', 'push', 'sms'] as const;

function asRecord(value: unknown): Record<string, unknown> {
    return value !== null && typeof value === 'object' && !Array.isArray(value)
        ? (value as Record<string, unknown>)
        : {};
}

function textOf(attrs: Record<string, unknown>, key: string): string {
    const value = attrs[key];
    return typeof value === 'string' ? value.trim() : '';
}

/** Privacy-safe display name from profile attributes; null when only the id is known. */
export function displayName(attributes: unknown): string | null {
    const attrs = asRecord(attributes);
    for (const key of ['name', 'full_name', 'display_name']) {
        const value = textOf(attrs, key);
        if (value) return value;
    }
    const joined = `${textOf(attrs, 'first_name')} ${textOf(attrs, 'last_name')}`.trim();
    return joined || null;
}

export function shortIdText(value: string): string {
    return value.length > 18 ? `${value.slice(0, 8)}…${value.slice(-4)}` : value;
}

export function profileLabel(profile: { user_id: string; attributes?: unknown }): string {
    return displayName(profile.attributes) ?? profile.user_id;
}

export function rowLabel(row: { user_id: string; attributes?: unknown }): string {
    return displayName(row.attributes) ?? row.user_id;
}

/** Heading text: a real name when recorded, otherwise the shortened id (full id stays in the description). */
export function headingTitle(profile: { user_id: string; attributes?: unknown }): string {
    return displayName(profile.attributes) ?? shortIdText(profile.user_id);
}

/**
 * Directory identifier cell: name on the main line with the short id below it, or the
 * shortened id alone. The full id is never printed twice in one row.
 */
export function identifierDisplay(row: { user_id: string; attributes?: unknown }): {
    primary: string;
    primaryIsId: boolean;
    secondaryId: string | null;
} {
    const name = displayName(row.attributes);
    if (name) {
        return { primary: name, primaryIsId: false, secondaryId: row.user_id };
    }
    return { primary: row.user_id, primaryIsId: true, secondaryId: null };
}

export function buildProfilesQuery(filters: ProfileFilters, offset: number, extraAttr?: string): string {
    const params = new URLSearchParams();
    if (filters.q) params.set('q', filters.q);
    if (filters.status) params.set('status', filters.status);
    if (filters.consent_channel) params.set('consent_channel', filters.consent_channel);
    if (filters.consent_purpose) params.set('consent_purpose', filters.consent_purpose);
    if (filters.consent_status) params.set('consent_status', filters.consent_status);
    if (filters.consent_preset && filters.consent_preset !== 'all') {
        params.set('consent_preset', filters.consent_preset);
    }
    for (const chip of filters.attributes ?? []) {
        params.append('attr', `${chip.key}=${chip.value}`);
    }
    if (extraAttr) {
        params.append('attr', extraAttr);
    }
    if (offset > 0) {
        params.set('cursor', String(offset));
    }
    const query = params.toString();
    return query ? `/profiles?${query}` : '/profiles';
}

/** Select state for the consent preset control, derived from the server filters. */
export function consentPresetFromFilters(filters: ProfileFilters): string {
    if (filters.consent_preset) return filters.consent_preset;
    if (filters.consent_status === 'revoked') return 'suppressed';
    if (filters.consent_channel === 'email' && filters.consent_status === 'granted') return 'email-only';
    if (filters.consent_status === 'granted') return 'opted-in';
    return 'all';
}

export function attributeEntries(attributes: unknown, limit = 3): Array<[string, string]> {
    return Object.entries(asRecord(attributes))
        .filter(([key]) => !['name', 'full_name', 'display_name', 'first_name', 'last_name'].includes(key))
        .slice(0, limit)
        .map(([key, value]) => [
            key,
            typeof value === 'object' && value !== null ? JSON.stringify(value) : String(value),
        ]);
}

export function consentBadgeForRow(row: ProfileDirectoryRow): { label: string; className: string } {
    if (row.status === 'erased') {
        return { label: 'Erased', className: 'bg-destructive-tint text-on-destructive-tint' };
    }
    if (row.status === 'merged') {
        return { label: 'Merged', className: 'bg-muted text-muted-foreground' };
    }
    const consents = row.consents;
    if (consents) {
        const granted = typeof consents.granted === 'number' ? consents.granted : 0;
        const denied = typeof consents.denied === 'number' ? consents.denied : 0;
        const revoked = typeof consents.revoked === 'number' ? consents.revoked : 0;
        const grantedChannels = Array.isArray(consents.granted_channels)
            ? consents.granted_channels.filter((c): c is string => typeof c === 'string')
            : null;
        if (grantedChannels) {
            if (grantedChannels.length === 0) {
                return denied + revoked > 0
                    ? { label: 'Suppressed', className: 'bg-destructive-tint text-on-destructive-tint' }
                    : { label: 'No consent', className: 'bg-muted text-muted-foreground' };
            }
            if (grantedChannels.length === 1) {
                const only = grantedChannels[0];
                if (only === 'email') {
                    return { label: 'Email Only', className: 'bg-info-tint text-on-info-tint' };
                }
                const label = `${only.charAt(0).toUpperCase()}${only.slice(1)} Only`;
                return { label, className: 'bg-info-tint text-on-info-tint' };
            }
            return { label: 'Opted In', className: 'bg-success-tint text-on-success-tint' };
        }
        if (granted > 0 && denied + revoked === 0) {
            return { label: 'Opted In', className: 'bg-success-tint text-on-success-tint' };
        }
        if (granted > 0) {
            return { label: 'Partial', className: 'bg-warning-tint text-on-warning-tint' };
        }
        if (denied + revoked > 0) {
            return { label: 'Suppressed', className: 'bg-destructive-tint text-on-destructive-tint' };
        }
    }
    return { label: 'No consent', className: 'bg-muted text-muted-foreground' };
}

export function consentLabelForEligibility(
    eligibility: Array<{ channel: string; status?: string }>,
    suppressed?: boolean,
): { label: string; tone: string } {
    if (
        suppressed ||
        (!eligibility.some((e) => e.status === 'granted') &&
            eligibility.some((e) => e.status === 'revoked' || e.status === 'denied'))
    ) {
        return { label: 'Suppressed', tone: 'bg-destructive-tint text-on-destructive-tint' };
    }
    const grantedChannels = eligibility.filter((e) => e.status === 'granted').map((e) => e.channel);
    if (grantedChannels.length === 0) {
        return { label: 'No consent', tone: 'bg-muted text-muted-foreground' };
    }
    if (grantedChannels.length === 1 && grantedChannels[0] === 'email') {
        return { label: 'Email Only', tone: 'bg-info-tint text-on-info-tint' };
    }
    if (grantedChannels.length === 1) {
        const only = grantedChannels[0];
        return {
            label: `${only.charAt(0).toUpperCase()}${only.slice(1)} Only`,
            tone: 'bg-info-tint text-on-info-tint',
        };
    }
    return { label: 'Opted In', tone: 'bg-success-tint text-on-success-tint' };
}

function latestConsentFor(consents: Consent[] | undefined, channel: string): Consent | null {
    if (!consents) return null;
    const matching = consents.filter((c) => c.channel === channel);
    if (matching.length === 0) return null;
    return (
        [...matching].sort((a, b) =>
            (b.occurred_at ?? b.recorded_at ?? '').localeCompare(a.occurred_at ?? a.recorded_at ?? ''),
        )[0] ?? null
    );
}

export function channelEligibility(profile: Profile, consents: Consent[] | undefined, activeDevices = 0) {
    const identifierTypes = new Set(profile.identifiers.map((id) => id.type));
    return CONSENT_CHANNELS.map((channel) => {
        const latest = latestConsentFor(consents, channel);
        const hasContact =
            channel === 'email'
                ? identifierTypes.has('email')
                : channel === 'sms'
                  ? identifierTypes.has('phone')
                  : activeDevices > 0;
        let state = 'No consent recorded';
        let tone: 'default' | 'secondary' | 'destructive' | 'outline' = 'secondary';
        if (profile.suppressed) {
            state = 'Suppressed';
            tone = 'destructive';
        } else if (latest && (latest.status === 'denied' || latest.status === 'revoked')) {
            state = `Consent ${latest.status}`;
            tone = 'destructive';
        } else if (!hasContact) {
            state = channel === 'push' ? 'No devices' : 'No contact identifier';
            tone = 'secondary';
        } else if (latest?.status === 'granted') {
            state = channel === 'push' ? `${activeDevices} token${activeDevices === 1 ? '' : 's'}` : 'Verified';
            tone = 'default';
        } else if (channel === 'sms') {
            state = 'Unverified';
        } else if (channel === 'push') {
            state = `${activeDevices} token${activeDevices === 1 ? '' : 's'} · no consent`;
        }
        return { channel, state, tone, purpose: latest?.purpose, status: latest?.status };
    });
}

export function relativeShort(iso?: string | null): string {
    if (!iso) return '—';
    const date = new Date(iso);
    if (Number.isNaN(date.getTime())) return iso;
    const minutes = Math.floor((Date.now() - date.getTime()) / 60_000);
    if (minutes < 1) return 'just now';
    if (minutes < 60) return `${minutes}m ago`;
    const hours = Math.floor(minutes / 60);
    if (hours < 24) return `${hours}h ago`;
    return `${Math.floor(hours / 24)}d ago`;
}
