import * as React from 'react';

import { router } from '@inertiajs/react';
import { MagnifyingGlassIcon } from '@phosphor-icons/react';

import { usePermissions } from '../lib/session';
import { cn } from '../lib/utils';
import { filterCommands, GO_SHORTCUTS } from '../lib/navigation';
import type { NavItem } from '../lib/navigation';
import { Dialog, DialogContent, DialogDescription, DialogTitle } from './ui/dialog';
import { Input } from './ui/input';

export function CommandPalette({ open, onOpenChange }: { open: boolean; onOpenChange: (open: boolean) => void }) {
    const [query, setQuery] = React.useState('');
    const [activeIndex, setActiveIndex] = React.useState(0);
    const listRef = React.useRef<HTMLDivElement>(null);

    const { canManage, canImport, canErase } = usePermissions();
    const filtered = filterCommands(query);
    // Quick actions honor the (possibly preview-reduced) session capabilities.
    const actions = filtered.actions.filter((item) => {
        if (item.label === 'New journey') return canManage;
        if (item.label === 'New import') return canImport;
        if (item.label === 'Create erasure request') return canErase;
        return true;
    });
    const pages = filtered.pages;
    const flat = [...actions, ...pages];

    React.useEffect(() => {
        if (open) {
            setQuery('');
            setActiveIndex(0);
        }
    }, [open]);

    React.useEffect(() => {
        setActiveIndex(0);
    }, [query]);

    React.useEffect(() => {
        if (!open) {
            return;
        }
        const node = listRef.current?.querySelector<HTMLElement>(`[data-command-index="${activeIndex}"]`);
        node?.scrollIntoView({ block: 'nearest' });
    }, [activeIndex, open]);

    const navigate = (item: NavItem) => {
        onOpenChange(false);
        router.visit(item.href);
    };

    const handleKeyDown = (event: React.KeyboardEvent<HTMLInputElement>) => {
        if (event.key === 'ArrowDown') {
            event.preventDefault();
            setActiveIndex((current) => (flat.length === 0 ? 0 : (current + 1) % flat.length));
        } else if (event.key === 'ArrowUp') {
            event.preventDefault();
            setActiveIndex((current) => (flat.length === 0 ? 0 : (current - 1 + flat.length) % flat.length));
        } else if (event.key === 'Enter' && flat[activeIndex]) {
            event.preventDefault();
            navigate(flat[activeIndex]);
        }
    };

    const renderItems = (items: NavItem[], offset: number) =>
        items.map((item, index) => {
            const flatIndex = offset + index;
            const Icon = item.icon;
            return (
                <button
                    key={`${item.href}-${item.label}`}
                    type="button"
                    data-command-index={flatIndex}
                    onClick={() => navigate(item)}
                    onMouseEnter={() => setActiveIndex(flatIndex)}
                    className={cn(
                        'flex w-full items-center gap-2.5 px-3 py-2 text-left text-sm transition-colors',
                        flatIndex === activeIndex
                            ? 'bg-muted text-foreground'
                            : 'text-muted-foreground hover:text-foreground',
                    )}
                >
                    <Icon className="size-4 shrink-0" aria-hidden="true" />
                    <span className="min-w-0 flex-1 truncate">{item.label}</span>
                    {(() => {
                        const key = Object.entries(GO_SHORTCUTS).find(([, href]) => href === item.href)?.[0];
                        return key ? (
                            <span className="text-[11px] tracking-wide text-muted-foreground uppercase">
                                G {key}
                            </span>
                        ) : (
                            <span className="font-mono text-[10px] text-muted-foreground">{item.href}</span>
                        );
                    })()}
                </button>
            );
        });

    return (
        <Dialog open={open} onOpenChange={onOpenChange}>
            <DialogContent
                className="top-[15%] max-h-[75vh] max-w-lg translate-y-0 gap-0 overflow-hidden p-0"
                showCloseButton={false}
            >
                <DialogTitle className="sr-only">Command palette</DialogTitle>
                <DialogDescription className="sr-only">
                    Jump to a console screen or start a common action.
                </DialogDescription>
                <div className="flex h-12 items-center gap-2 border-b border-border px-4">
                    <MagnifyingGlassIcon className="size-4 shrink-0 text-muted-foreground" aria-hidden="true" />
                    <Input
                        autoFocus
                        value={query}
                        onChange={(event) => setQuery(event.target.value)}
                        onKeyDown={handleKeyDown}
                        placeholder="Type a screen or action..."
                        aria-label="Command palette search"
                        className="h-11 border-0 bg-transparent p-0 focus-visible:ring-0"
                    />
                    <button
                        type="button"
                        onClick={() => onOpenChange(false)}
                        aria-label="Close command palette"
                        className="shrink-0 rounded-sm bg-muted px-1.5 py-1.5 font-mono text-[11px] leading-none text-muted-foreground hover:text-foreground"
                    >
                        ESC
                    </button>
                </div>
                <div ref={listRef} className="max-h-72 overflow-y-auto py-2">
                    {flat.length === 0 ? (
                        <p className="px-4 py-8 text-center text-sm text-muted-foreground">
                            No screens or actions match “{query}”.
                        </p>
                    ) : (
                        <>
                            {actions.length > 0 ? (
                                <div className="mb-2">
                                    <p className="px-3 py-1.5 text-[10px] font-semibold tracking-widest text-muted-foreground uppercase">
                                        Quick actions
                                    </p>
                                    {renderItems(actions, 0)}
                                </div>
                            ) : null}
                            {pages.length > 0 ? (
                                <div>
                                    <p className="px-3 py-1.5 text-[10px] font-semibold tracking-widest text-muted-foreground uppercase">
                                        Screens
                                    </p>
                                    {renderItems(pages, actions.length)}
                                </div>
                            ) : null}
                        </>
                    )}
                </div>
                <div className="flex items-center justify-between border-t border-border bg-muted/30 px-3 py-2 text-[10px] tracking-wide text-muted-foreground uppercase">
                    <span>↑↓ navigate · ↵ open</span>
                    <span>⌘K toggle</span>
                </div>
            </DialogContent>
        </Dialog>
    );
}
