import * as React from 'react';

import { MagnifyingGlassIcon } from '@phosphor-icons/react';

import { ProviderLogo } from '../providers/ProviderLogo';
import { EmptyState } from '../shared';
import { Button } from '../ui/button';
import { Input } from '../ui/input';
import { filterChannelProviders } from '../../lib/channels';
import type { ChannelProviderManifest } from '../../lib/types';
import { cn } from '../../lib/utils';

export function ProviderPicker({
    manifests,
    channel,
    selectedKey,
    onSelect,
    query,
    onQueryChange,
    loading = false,
    error,
    onRetry,
    onBrowseAll,
    onCustomProvider,
    canManage,
}: {
    manifests: ChannelProviderManifest[];
    channel: string;
    selectedKey: string | null;
    onSelect: (manifest: ChannelProviderManifest) => void;
    query: string;
    onQueryChange: (query: string) => void;
    loading?: boolean;
    error?: string | null;
    onRetry?: () => void;
    onBrowseAll?: () => void;
    onCustomProvider?: () => void;
    canManage?: boolean;
}) {
    const visible = React.useMemo(() => filterChannelProviders(manifests, channel, query), [manifests, channel, query]);

    return (
        <section aria-labelledby="provider-picker-heading" className="space-y-3">
            <div className="flex flex-wrap items-end justify-between gap-3">
                <div>
                    <h2 id="provider-picker-heading" className="font-heading text-base font-semibold">
                        Choose a provider
                    </h2>
                    <p className="text-[13px] text-muted-foreground">
                        Providers available for this channel. Logos are local brand assets; missing marks use a text
                        fallback.
                    </p>
                </div>
                <div className="flex flex-wrap gap-2">
                    {onBrowseAll ? (
                        <Button type="button" variant="outline" size="sm" onClick={onBrowseAll}>
                            Browse all providers
                        </Button>
                    ) : null}
                    {canManage && onCustomProvider ? (
                        <Button type="button" variant="outline" size="sm" onClick={onCustomProvider}>
                            Add custom provider
                        </Button>
                    ) : null}
                </div>
            </div>

            <div className="max-w-md">
                <label htmlFor="provider-search" className="mb-1 block text-sm font-medium">
                    Search providers
                </label>
                <div className="relative">
                    <MagnifyingGlassIcon
                        aria-hidden="true"
                        className="pointer-events-none absolute top-1/2 left-2.5 size-4 -translate-y-1/2 text-muted-foreground"
                    />
                    <Input
                        id="provider-search"
                        type="search"
                        value={query}
                        onChange={(event) => onQueryChange(event.target.value)}
                        placeholder="Search by provider name or key…"
                        className="pl-8"
                    />
                </div>
            </div>

            {loading ? (
                <p role="status" aria-live="polite" className="text-sm text-muted-foreground">
                    Loading providers…
                </p>
            ) : error ? (
                <div
                    role="alert"
                    className="flex flex-wrap items-center gap-3 border border-border bg-warning-tint px-4 py-3 text-sm text-on-warning-tint"
                >
                    <span className="min-w-0 flex-1">{error}</span>
                    {onRetry ? (
                        <Button type="button" size="sm" variant="outline" onClick={onRetry}>
                            Retry
                        </Button>
                    ) : null}
                </div>
            ) : visible.length === 0 ? (
                <EmptyState
                    title="No providers match"
                    message={
                        manifests.length === 0
                            ? 'No providers are available for this channel yet. Add a custom provider or return to Channels.'
                            : 'No provider matches that search. Try a provider name, key or source.'
                    }
                />
            ) : (
                <ul className="grid grid-cols-1 gap-3 sm:grid-cols-2" aria-label="Channel providers">
                    {visible.map((manifest) => {
                        const selected = selectedKey === manifest.provider_key;
                        return (
                            <li key={manifest.provider_key}>
                                <button
                                    type="button"
                                    aria-pressed={selected}
                                    onClick={() => onSelect(manifest)}
                                    className={cn(
                                        'flex h-full w-full items-start gap-3 border p-3 text-left transition-colors focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none',
                                        selected
                                            ? 'border-primary bg-primary-tint text-on-primary-tint'
                                            : 'border-border bg-card hover:bg-muted/40',
                                    )}
                                >
                                    <ProviderLogo
                                        providerKey={manifest.provider_key}
                                        name={manifest.name}
                                        logo={manifest.logo}
                                        short={manifest.short}
                                    />
                                    <span className="min-w-0 flex-1">
                                        <span className="flex flex-wrap items-center gap-1.5">
                                            <span className="font-medium">{manifest.name}</span>
                                            <span className="border border-border bg-muted px-1.5 py-0.5 text-[10px] text-muted-foreground uppercase">
                                                {manifest.source === 'custom' ? 'Custom' : 'Built in'}
                                            </span>
                                            {manifest.deprecated ? (
                                                <span className="bg-warning-tint px-1.5 py-0.5 text-[10px] text-on-warning-tint">
                                                    Deprecated
                                                </span>
                                            ) : null}
                                        </span>
                                        <span className="mt-1 block text-xs text-muted-foreground">
                                            {manifest.provider_label && manifest.provider_label !== manifest.name
                                                ? `${manifest.provider_label} · `
                                                : ''}
                                            <code className="font-mono">{manifest.provider_key}</code>
                                        </span>
                                        {manifest.description ? (
                                            <span className="mt-1 line-clamp-2 block text-xs text-muted-foreground">
                                                {manifest.description}
                                            </span>
                                        ) : null}
                                    </span>
                                </button>
                            </li>
                        );
                    })}
                </ul>
            )}
        </section>
    );
}
