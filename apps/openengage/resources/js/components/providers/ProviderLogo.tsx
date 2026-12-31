import * as React from 'react';

import { brandFallbackLabel, providerBrandFor } from '../../lib/providerBrand';
import { cn } from '../../lib/utils';

export interface ProviderLogoProps {
    providerKey?: string | null;
    name?: string | null;
    /** Server logo metadata (only `key` is used; remote `src` is never rendered). */
    logo?: { key?: string | null; src?: string | null; alt?: string | null } | null;
    short?: string | null;
    size?: 'sm' | 'md' | 'lg';
    /** True when a visible label sits next to the logo (default); pass false to expose alt text. */
    decorative?: boolean;
    className?: string;
}

const SIZE_CLASS: Record<NonNullable<ProviderLogoProps['size']>, string> = {
    sm: 'size-8 text-[10px]',
    md: 'size-10 text-[11px]',
    lg: 'size-12 text-xs',
};

/** Fixed-square brand-safe plate around a local W10 SVG, with monogram fallback. */
export function ProviderLogo({
    providerKey,
    name,
    logo,
    short,
    size = 'md',
    decorative = true,
    className,
}: ProviderLogoProps) {
    const asset = providerBrandFor(providerKey, logo);
    const [failedSrc, setFailedSrc] = React.useState<string | null>(null);
    const failed = asset !== null && failedSrc === asset.src;
    const label = logo?.alt || name || asset?.alt || providerKey || 'Provider';
    const fallback = brandFallbackLabel(name ?? asset?.alt, providerKey ?? asset?.key, short);
    const plateClass = cn(
        'inline-flex shrink-0 items-center justify-center overflow-hidden border border-border',
        SIZE_CLASS[size],
        asset && !failed ? 'bg-white' : 'bg-muted text-muted-foreground',
        className,
    );

    if (asset && !failed) {
        return (
            <span className={plateClass}>
                <img
                    src={asset.src}
                    alt={decorative ? '' : label}
                    aria-hidden={decorative ? true : undefined}
                    loading="lazy"
                    decoding="async"
                    className="h-full w-full object-contain p-1"
                    onError={() => setFailedSrc(asset.src)}
                />
            </span>
        );
    }

    return (
        <span
            className={plateClass}
            aria-hidden={decorative ? true : undefined}
            role={decorative ? undefined : 'img'}
            aria-label={decorative ? undefined : label}
        >
            <span className="font-semibold tracking-tight" aria-hidden="true">
                {fallback}
            </span>
        </span>
    );
}

export default ProviderLogo;
