/** Identity / consent summaries derived from a persisted or previewed mapping. */

interface ProfileMapping {
    identifiers?: Array<{ type?: string }>;
    consents?: Array<{ channel?: string }>;
}

function profileOf(mapping: unknown): ProfileMapping | null {
    if (mapping === null || typeof mapping !== 'object') return null;
    const profile = (mapping as { profile?: unknown }).profile;
    return profile !== null && typeof profile === 'object' ? (profile as ProfileMapping) : null;
}

export function mappingIdentifiers(mapping: unknown): string[] {
    const profile = profileOf(mapping);
    return (profile?.identifiers ?? []).map((entry) => entry.type ?? '').filter(Boolean);
}

export function mappingConsentChannels(mapping: unknown): string[] {
    const profile = profileOf(mapping);
    return (profile?.consents ?? []).map((entry) => entry.channel ?? '').filter(Boolean);
}

/** "Primary: external_id · Fallback: email" — null when nothing is mapped. */
export function identitySummary(mapping: unknown): string | null {
    const types = mappingIdentifiers(mapping);
    if (types.length === 0) return null;
    const [primary, ...fallback] = types;
    return fallback.length > 0 ? `Primary: ${primary} · Fallback: ${fallback.join(', ')}` : `Primary: ${primary}`;
}

export function consentSummary(mapping: unknown): string | null {
    const channels = mappingConsentChannels(mapping);
    return channels.length > 0 ? `Consent imported for: ${channels.join(', ')}` : null;
}
