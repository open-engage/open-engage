import * as React from 'react';

import { Popover } from '@base-ui/react/popover';
import { Link, router, usePage } from '@inertiajs/react';
import {
    CaretDownIcon,
    CaretRightIcon,
    CheckIcon,
    ListIcon,
    MagnifyingGlassIcon,
    SignOutIcon,
    SidebarSimpleIcon,
} from '@phosphor-icons/react';

import { CommandPalette } from '../components/command-palette';
import { ChannelStatusBadge, StatusIcon } from '../components/channels/ChannelStatusBadge';
import { ProviderLogo } from '../components/providers/ProviderLogo';
import { Button } from '../components/ui/button';
import {
    Dialog,
    DialogContent,
    DialogDescription,
    DialogFooter,
    DialogHeader,
    DialogTitle,
} from '../components/ui/dialog';
import { Sheet, SheetContent, SheetHeader, SheetTitle, SheetTrigger } from '../components/ui/sheet';
import {
    channelIndicator,
    channelStatusCopy,
    deriveChannelCounts,
    indicatorIcon,
    isProviderChannel,
    statusToneClass,
} from '../lib/channels';
import { activeNavItem, isEditableTarget, isNavItemActive, PRIMARY_NAV_GROUPS, reduceGoKey } from '../lib/navigation';
import type { GoKeyState } from '../lib/navigation';
import type { ConsoleNavResponse } from '../lib/types';
import { ROLE_PREVIEW_OPTIONS, setPreviewRole, usePreviewRole, useRawSession, useSession } from '../lib/session';
import type { PreviewRole } from '../lib/session';
import { toast } from '../lib/toast';
import { cn } from '../lib/utils';

const SIDEBAR_KEY = 'oe:sidebar-collapsed';
const IDLE_GO: GoKeyState = { pending: false, startedAt: 0 };

function useConsoleNav(url: string): ConsoleNavResponse | null {
    const [data, setData] = React.useState<ConsoleNavResponse | null>(null);
    React.useEffect(() => {
        let cancelled = false;
        fetch('/console/nav', { credentials: 'same-origin' })
            .then((response) => (response.ok ? response.json() : null))
            .then((payload: ConsoleNavResponse | null) => {
                if (!cancelled) {
                    setData(payload);
                }
            })
            .catch(() => {
                if (!cancelled) {
                    setData(null);
                }
            });
        return () => {
            cancelled = true;
        };
    }, [url]);
    return data;
}

function initials(name?: string | null, email?: string | null): string {
    const source = (name ?? email ?? 'OE').trim();
    const parts = source
        .replace(/@.*/, '')
        .split(/[\s._-]+/)
        .filter(Boolean);
    if (parts.length >= 2) {
        return `${parts[0][0] ?? ''}${parts[1][0] ?? ''}`.toUpperCase();
    }
    return source.slice(0, 2).toUpperCase();
}

function navCount(item: { badgeKey?: 'delivery_actionable' | 'imports_actionable' }, data: ConsoleNavResponse | null) {
    if (!item.badgeKey) {
        return null;
    }
    const value = data?.counts?.[item.badgeKey];
    return typeof value === 'number' && Number.isFinite(value) ? value : null;
}

function BrandMark() {
    return (
        <span className="flex size-7 shrink-0 items-center justify-center bg-primary text-primary-foreground">
            <svg className="size-5" viewBox="0 0 24 24" fill="none" aria-hidden="true">
                <path
                    d="M13 4H8.5C6.01472 4 4 6.01472 4 8.5V15.5C4 17.9853 6.01472 20 8.5 20H13V17H8.5C7.67157 17 7 16.3284 7 15.5V8.5C7 7.67157 7.67157 7 8.5 7H13V4Z"
                    fill="currentColor"
                />
                <rect x="15" y="4" width="5" height="3" rx="1.5" fill="currentColor" fillOpacity="0.5" />
                <rect x="10.5" y="10.5" width="9.5" height="3" rx="1.5" fill="currentColor" />
                <rect x="15" y="17" width="5" height="3" rx="1.5" fill="currentColor" fillOpacity="0.5" />
            </svg>
        </span>
    );
}

function NavLinks({
    onNavigate,
    collapsed,
    navData,
}: {
    onNavigate?: () => void;
    collapsed: boolean;
    navData: ConsoleNavResponse | null;
}) {
    const page = usePage();
    const active = activeNavItem(page.url);
    return (
        <nav aria-label="Primary navigation" className={cn('flex flex-col gap-4', collapsed ? 'p-2' : 'p-2')}>
            {PRIMARY_NAV_GROUPS.map((group) => (
                <div key={group.label}>
                    {!collapsed ? (
                        <p className="mb-1 px-2 text-[12px] font-medium tracking-wider text-muted-foreground uppercase">
                            {group.label}
                        </p>
                    ) : null}
                    <ul className="flex flex-col gap-1">
                        {group.items.map((item) => {
                            const isActive = active?.href === item.href || isNavItemActive(item, page.url);
                            const Icon = item.icon;
                            const count = navCount(item, navData);
                            const accessible =
                                count != null && count > 0 ? `${item.label}, ${count} actionable` : item.label;
                            return (
                                <li key={`${group.label}-${item.label}`}>
                                    <Link
                                        href={item.href}
                                        aria-label={accessible}
                                        aria-current={isActive ? 'page' : undefined}
                                        title={collapsed ? accessible : undefined}
                                        onClick={onNavigate}
                                        className={cn(
                                            'relative flex h-8 items-center gap-2 rounded-sm px-2 text-[13px] font-medium transition-colors duration-100 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring',
                                            collapsed && 'justify-center px-0',
                                            isActive
                                                ? 'bg-primary-tint text-on-primary-tint'
                                                : 'text-muted-foreground hover:bg-muted hover:text-foreground',
                                        )}
                                    >
                                        <Icon className="size-4 shrink-0" aria-hidden="true" />
                                        <span className={cn('min-w-0 flex-1 truncate', collapsed && 'sr-only')}>
                                            {item.label}
                                        </span>
                                        {count != null && count > 0 ? (
                                            <span
                                                aria-hidden="true"
                                                className={cn(
                                                    'shrink-0 bg-destructive-tint px-1 py-1 font-mono text-[10px] leading-none text-on-destructive-tint tabular-nums',
                                                    collapsed && 'absolute top-1 right-1 px-1 py-0',
                                                )}
                                            >
                                                {count > 999 ? '999+' : count}
                                            </span>
                                        ) : null}
                                    </Link>
                                </li>
                            );
                        })}
                    </ul>
                </div>
            ))}
        </nav>
    );
}

export default function DashboardLayout({ children }: { children: React.ReactNode }) {
    const page = usePage();
    const session = useSession();
    const rawSession = useRawSession();
    const previewRole = usePreviewRole();
    const navData = useConsoleNav(page.url);
    const [collapsed, setCollapsed] = React.useState(false);
    const [mobileOpen, setMobileOpen] = React.useState(false);
    const [commandOpen, setCommandOpen] = React.useState(false);
    const [sessionOpen, setSessionOpen] = React.useState(false);
    const [menuOpen, setMenuOpen] = React.useState(false);
    const [goState, setGoState] = React.useState<GoKeyState>(IDLE_GO);
    const commandReturnFocus = React.useRef<HTMLElement | null>(null);
    const sessionTriggerRef = React.useRef<HTMLButtonElement>(null);
    const menuRef = React.useRef<HTMLDivElement>(null);
    const active = activeNavItem(page.url);

    React.useEffect(() => {
        try {
            setCollapsed(window.localStorage.getItem(SIDEBAR_KEY) === '1');
        } catch {
            setCollapsed(false);
        }
    }, []);

    const toggleCollapsed = () => {
        setCollapsed((current) => {
            const next = !current;
            try {
                window.localStorage.setItem(SIDEBAR_KEY, next ? '1' : '0');
            } catch {
                // Preference persistence is best-effort when storage is blocked.
            }
            return next;
        });
    };

    const pathname = page.url.split(/[?#]/)[0];
    const previousPath = React.useRef(pathname);
    React.useEffect(() => {
        if (previousPath.current !== pathname) {
            document.getElementById('page-heading')?.focus({ preventScroll: true });
            previousPath.current = pathname;
        }
    }, [pathname]);

    React.useEffect(() => {
        if (!menuOpen) return;
        const onPointer = (event: MouseEvent) => {
            if (menuRef.current && !menuRef.current.contains(event.target as Node)) {
                setMenuOpen(false);
            }
        };
        const onKey = (event: KeyboardEvent) => {
            if (event.key === 'Escape') {
                setMenuOpen(false);
                sessionTriggerRef.current?.focus();
            }
        };
        document.addEventListener('mousedown', onPointer);
        document.addEventListener('keydown', onKey);
        return () => {
            document.removeEventListener('mousedown', onPointer);
            document.removeEventListener('keydown', onKey);
        };
    }, [menuOpen]);

    React.useEffect(() => {
        const onKeyDown = (event: KeyboardEvent) => {
            if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === 'k') {
                event.preventDefault();
                setCommandOpen((open) => {
                    if (!open) {
                        commandReturnFocus.current = document.activeElement as HTMLElement | null;
                    }
                    return !open;
                });
                return;
            }
            const overlayOpen =
                commandOpen ||
                sessionOpen ||
                mobileOpen ||
                menuOpen ||
                document.querySelector(
                    '[data-slot="dialog-content"][data-open], [data-slot="sheet-content"][data-open], [role="alertdialog"][data-open]',
                ) !== null;
            const result = reduceGoKey(goState, {
                key: event.key,
                metaKey: event.metaKey,
                ctrlKey: event.ctrlKey,
                altKey: event.altKey,
                shiftKey: event.shiftKey,
                editable: isEditableTarget(event.target),
                overlayOpen,
                now: Date.now(),
            });
            setGoState(result.state);
            if (result.handled) {
                event.preventDefault();
            }
            if (result.href) {
                router.visit(result.href);
            }
        };
        window.addEventListener('keydown', onKeyDown);
        return () => window.removeEventListener('keydown', onKeyDown);
    }, [goState, commandOpen, sessionOpen, mobileOpen, menuOpen]);

    const changeCommandOpen = (open: boolean) => {
        setCommandOpen(open);
        if (!open) {
            const target = commandReturnFocus.current;
            commandReturnFocus.current = null;
            if (target && target.isConnected) {
                window.requestAnimationFrame(() => target.focus());
            }
        }
    };

    const changeSessionOpen = (open: boolean) => {
        setSessionOpen(open);
        if (!open && sessionTriggerRef.current?.isConnected) {
            window.requestAnimationFrame(() => sessionTriggerRef.current?.focus());
        }
    };

    const logout = async () => {
        try {
            await fetch('/console/logout', {
                method: 'POST',
                headers: session?.csrf ? { 'X-CSRF-Token': session.csrf } : {},
                credentials: 'same-origin',
            });
        } catch {
            // The server-side session expires on its own; still leave the page.
        }
        setSessionOpen(false);
        toast.success('Signed out.');
        router.visit('/');
    };

    const displayName = session?.display_name ?? session?.email ?? 'API key';
    const roleLabel = session?.role ?? (session?.scopes?.length ? session.scopes.join(', ') : 'signed in');
    const navChannels = navData?.channels ?? [];
    const providerChannels = navChannels.filter(isProviderChannel);
    const counts = deriveChannelCounts(navData?.summary, navChannels);
    const indicator = channelIndicator(counts);
    const actionableFailure = (navData?.counts?.delivery_actionable ?? 0) + (navData?.counts?.imports_actionable ?? 0);

    return (
        <div
            className={cn(
                'oe-console dark min-h-screen bg-background text-foreground md:grid',
                collapsed ? 'md:grid-cols-[60px_minmax(0,1fr)]' : 'md:grid-cols-[232px_minmax(0,1fr)]',
            )}
        >
            <a
                href="#main-content"
                className="sr-only focus:not-sr-only focus:absolute focus:top-4 focus:left-4 focus:z-50 focus:bg-primary focus:px-3 focus:py-2 focus:text-sm focus:text-primary-foreground"
            >
                Skip to main content
            </a>

            <aside className="sticky top-0 hidden h-screen flex-col border-r border-border bg-card text-foreground md:flex">
                <div
                    className={cn(
                        'flex h-[52px] shrink-0 items-center justify-between border-b border-border px-4',
                        collapsed && 'h-auto min-h-[52px] flex-col justify-center gap-1 px-2 py-2',
                    )}
                >
                    <Link
                        href="/"
                        aria-label="Open-Engage overview"
                        className={cn(
                            'flex items-center gap-2 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring',
                            collapsed && 'justify-center',
                        )}
                    >
                        <BrandMark />
                        {!collapsed ? (
                            <span className="font-heading text-[14px] font-semibold tracking-tight text-foreground">
                                Open-Engage
                            </span>
                        ) : null}
                    </Link>
                    <button
                        type="button"
                        aria-label={collapsed ? 'Expand sidebar' : 'Collapse sidebar'}
                        title={collapsed ? 'Expand sidebar' : 'Collapse sidebar'}
                        onClick={toggleCollapsed}
                        className="inline-flex size-7 items-center justify-center rounded-sm text-muted-foreground transition-colors hover:bg-muted hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                    >
                        {collapsed ? (
                            <CaretRightIcon className="size-4" aria-hidden="true" />
                        ) : (
                            <SidebarSimpleIcon className="size-4" aria-hidden="true" />
                        )}
                    </button>
                </div>
                <div className="flex-1 overflow-y-auto">
                    <NavLinks collapsed={collapsed} navData={navData} />
                </div>
                <div className="border-t border-border p-3">
                    <p
                        title={
                            navData?.worker === 'ready'
                                ? 'Worker ready'
                                : navData?.worker === 'not_ready'
                                  ? 'Worker not ready'
                                  : 'Worker status unknown'
                        }
                        className={cn(
                            'flex items-center gap-2 text-[12px] text-muted-foreground tabular-nums',
                            collapsed && 'justify-center',
                        )}
                    >
                        <span
                            aria-hidden="true"
                            className={cn(
                                'inline-block size-2 shrink-0 rounded-full',
                                navData?.worker === 'ready'
                                    ? 'bg-success'
                                    : navData?.worker === 'not_ready'
                                      ? 'bg-destructive'
                                      : 'bg-muted-foreground/60',
                            )}
                        />
                        {!collapsed ? (
                            <span className="truncate font-mono">
                                {navData?.version ? `v${navData.version} · ` : ''}self-hosted
                            </span>
                        ) : null}
                    </p>
                </div>
            </aside>

            <div className="flex min-w-0 flex-col">
                <header className="sticky top-0 z-40 flex h-[52px] shrink-0 items-center justify-between gap-2 border-b border-border bg-card px-3 sm:px-6">
                    <div className="flex min-w-0 items-center gap-2">
                        <Sheet open={mobileOpen} onOpenChange={setMobileOpen}>
                            <SheetTrigger
                                render={
                                    <Button
                                        variant="outline"
                                        size="icon-sm"
                                        className="md:hidden"
                                        aria-label="Open navigation"
                                    />
                                }
                            >
                                <ListIcon aria-hidden="true" />
                            </SheetTrigger>
                            <SheetContent side="left" className="flex data-[side=left]:w-[232px] flex-col p-0">
                                <SheetHeader className="border-b border-border px-4 py-4 text-left">
                                    <SheetTitle className="sr-only">Navigation</SheetTitle>
                                    <Link href="/" className="flex items-center gap-2">
                                        <BrandMark />
                                        <span className="font-heading text-[14px] font-semibold">Open-Engage</span>
                                    </Link>
                                </SheetHeader>
                                <div className="flex-1 overflow-y-auto">
                                    <NavLinks
                                        collapsed={false}
                                        navData={navData}
                                        onNavigate={() => setMobileOpen(false)}
                                    />
                                </div>
                                <div className="border-t border-border p-3">
                                    <p className="font-mono text-[12px] text-muted-foreground">
                                        {navData?.version ? `v${navData.version} · ` : ''}self-hosted
                                    </p>
                                </div>
                            </SheetContent>
                        </Sheet>
                        <nav aria-label="Breadcrumb" className="flex min-w-0 items-center gap-2 text-[12px]">
                            <span className="hidden whitespace-nowrap text-muted-foreground sm:inline">
                                Open-Engage
                            </span>
                            <span className="hidden text-muted-foreground sm:inline" aria-hidden="true">
                                /
                            </span>
                            <span className="truncate text-[13px] font-medium text-foreground">
                                {active?.label ?? 'Console'}
                            </span>
                            {page.url.startsWith('/journeys/') && page.url !== '/journeys' ? (
                                <>
                                    <span className="hidden text-muted-foreground sm:inline" aria-hidden="true">
                                        /
                                    </span>
                                    <span className="hidden text-[13px] font-medium text-foreground sm:inline">
                                        Canvas
                                    </span>
                                </>
                            ) : null}
                        </nav>
                    </div>

                    <div className="flex items-center gap-2">
                        <Link
                            href="/channels"
                            aria-label={indicator.ariaLabel}
                            className={cn(
                                'inline-flex h-7 shrink-0 items-center gap-1 px-2 text-xs font-medium whitespace-nowrap focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring lg:hidden',
                                statusToneClass(indicator.tone),
                            )}
                        >
                            <StatusIcon icon={indicatorIcon(indicator.tone)} />
                            <span className="hidden sm:inline">{indicator.text}</span>
                        </Link>
                        <Button
                            type="button"
                            variant="outline"
                            size="sm"
                            className="hidden h-8 w-56 justify-between border-border bg-surface px-3 text-muted-foreground hover:border-muted-foreground/40 hover:text-foreground xl:inline-flex"
                            onClick={() => {
                                commandReturnFocus.current = document.activeElement as HTMLElement | null;
                                setCommandOpen(true);
                            }}
                            aria-label="Open command palette"
                        >
                            <span className="flex items-center gap-2">
                                <MagnifyingGlassIcon className="size-4" aria-hidden="true" />
                                <span className="text-[12px] font-normal">Jump to screen...</span>
                            </span>
                            <kbd className="rounded-sm border border-border bg-muted px-1 py-1 font-mono text-[11px] leading-none text-muted-foreground">
                                ⌘K
                            </kbd>
                        </Button>
                        <Button
                            type="button"
                            variant="outline"
                            size="icon-sm"
                            className="h-8 w-8 xl:hidden"
                            aria-label="Open command palette"
                            onClick={() => {
                                commandReturnFocus.current = document.activeElement as HTMLElement | null;
                                setCommandOpen(true);
                            }}
                        >
                            <MagnifyingGlassIcon aria-hidden="true" />
                        </Button>

                        <Popover.Root>
                            <Popover.Trigger
                                openOnHover
                                delay={150}
                                closeDelay={150}
                                aria-label={indicator.ariaLabel}
                                className={cn(
                                    'hidden h-7 shrink-0 items-center gap-1 px-2 text-xs font-medium whitespace-nowrap focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring lg:inline-flex',
                                    statusToneClass(indicator.tone),
                                )}
                            >
                                <StatusIcon icon={indicatorIcon(indicator.tone)} />
                                {indicator.text}
                            </Popover.Trigger>
                            <Popover.Portal>
                                <Popover.Positioner align="end" sideOffset={6} className="z-50">
                                    <Popover.Popup
                                        data-slot="popover-content"
                                        className="w-80 border border-border bg-popover p-3 text-xs text-popover-foreground shadow-md"
                                    >
                                        <Popover.Title className="mb-1 font-heading text-sm font-semibold">
                                            Channels
                                        </Popover.Title>
                                        <p className="mb-2 text-muted-foreground">{indicator.summary}</p>
                                        {indicator.unavailable ? (
                                            <p className="text-muted-foreground">
                                                Channel summary could not be read. Open Channels to retry.
                                            </p>
                                        ) : (
                                            <ul className="space-y-1.5" aria-label="Channel status">
                                                {navChannels.map((channel) => {
                                                    const copy = channelStatusCopy(channel.status, channel.detail);
                                                    const rowHref = channel.builtin
                                                        ? '/delivery-logs?channel=in_app'
                                                        : channel.channel === 'webhook'
                                                          ? '/destinations'
                                                          : '/channels';
                                                    return (
                                                        <li key={channel.key} className="space-y-1">
                                                            <div className="flex items-center justify-between gap-2">
                                                                <Link
                                                                    href={rowHref}
                                                                    className="font-medium hover:underline focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                                                                >
                                                                    {channel.label}
                                                                </Link>
                                                                <ChannelStatusBadge copy={copy} />
                                                            </div>
                                                            {channel.default_provider_name ? (
                                                                <div className="flex items-center gap-1.5 pl-0.5 text-muted-foreground">
                                                                    <ProviderLogo
                                                                        providerKey={channel.default_provider_key}
                                                                        name={channel.default_provider_name}
                                                                        logo={{ key: channel.logo_key }}
                                                                        size="sm"
                                                                    />
                                                                    <span className="min-w-0 truncate">
                                                                        Default: {channel.default_provider_name}
                                                                        {channel.default_connection_name
                                                                            ? ` · ${channel.default_connection_name}`
                                                                            : ''}
                                                                    </span>
                                                                </div>
                                                            ) : null}
                                                            {channel.channel === 'webhook' ? (
                                                                <Link
                                                                    href="/destinations"
                                                                    className="inline-block text-[11px] text-on-primary-tint hover:underline focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                                                                >
                                                                    Manage destinations →
                                                                </Link>
                                                            ) : null}
                                                        </li>
                                                    );
                                                })}
                                            </ul>
                                        )}
                                        {providerChannels.length > 0 ? (
                                            <p className="mt-2 text-[11px] text-muted-foreground">
                                                Counted: {counts.configured ?? 0}/{counts.total} provider channels
                                                (in-app excluded).
                                            </p>
                                        ) : null}
                                        {actionableFailure > 0 && (
                                            <p className="mt-2 text-on-warning-tint">{actionableFailure} in review</p>
                                        )}
                                        <div className="mt-3 flex flex-wrap gap-x-3 gap-y-2 border-t border-border pt-2 text-on-primary-tint">
                                            <Link href="/channels" className="hover:underline">
                                                Manage channels
                                            </Link>
                                            <Link href="/destinations" className="hover:underline">
                                                Destinations
                                            </Link>
                                            <Link href="/sends" className="hover:underline">
                                                Sends
                                            </Link>
                                            <Link href="/privacy" className="hover:underline">
                                                Privacy
                                            </Link>
                                        </div>
                                    </Popover.Popup>
                                </Popover.Positioner>
                            </Popover.Portal>
                        </Popover.Root>

                        <div className="relative" ref={menuRef}>
                            <button
                                ref={sessionTriggerRef}
                                type="button"
                                onClick={() => setMenuOpen((open) => !open)}
                                aria-haspopup="menu"
                                aria-expanded={menuOpen}
                                aria-label="Account and permission preview"
                                className="inline-flex h-8 items-center gap-2 rounded-sm border border-border bg-card px-2 text-[12px] transition-colors hover:bg-muted focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                            >
                                <span className="inline-flex size-5 items-center justify-center rounded-full bg-primary-tint text-[12px] font-medium text-on-primary-tint">
                                    {initials(session?.display_name, session?.email)}
                                </span>
                                <span className="hidden max-w-32 truncate font-medium text-foreground sm:inline">
                                    {displayName}
                                </span>
                                <span className="hidden rounded-sm bg-muted px-1 py-1 text-[11px] leading-none text-muted-foreground capitalize sm:inline">
                                    {previewRole === 'growth'
                                        ? 'Growth / CRM'
                                        : previewRole === 'analyst'
                                          ? 'Analyst'
                                          : roleLabel}
                                </span>
                                <CaretDownIcon
                                    className="hidden size-3.5 text-muted-foreground sm:block"
                                    aria-hidden="true"
                                />
                            </button>
                            {menuOpen ? (
                                <div
                                    role="menu"
                                    aria-label="Account menu"
                                    className="absolute top-10 right-0 z-50 w-64 border border-border bg-card p-1 text-foreground shadow-md"
                                >
                                    <p className="px-2 py-1 text-[11px] font-medium text-muted-foreground">
                                        Preview Permission State
                                    </p>
                                    {ROLE_PREVIEW_OPTIONS.map((option) => {
                                        const actual = new Set(rawSession?.scopes ?? []);
                                        const allowed = option.scopes.every((scope) => actual.has(scope));
                                        const rawRole = rawSession?.role;
                                        const currentValue =
                                            previewRole ??
                                            (rawRole === 'growth'
                                                ? 'growth'
                                                : rawRole === 'analyst'
                                                  ? 'analyst'
                                                  : 'admin');
                                        const selected = currentValue === option.value;
                                        return (
                                            <button
                                                key={option.value}
                                                type="button"
                                                role="menuitemradio"
                                                aria-checked={selected}
                                                disabled={!allowed}
                                                title={option.description}
                                                onClick={() => {
                                                    setPreviewRole(
                                                        option.value === 'admin' ? null : (option.value as PreviewRole),
                                                    );
                                                    setMenuOpen(false);
                                                }}
                                                className={cn(
                                                    'flex w-full items-center justify-between gap-2 px-2 py-1.5 text-left text-[13px] hover:bg-muted disabled:cursor-not-allowed disabled:opacity-40',
                                                    selected ? 'text-foreground' : 'text-muted-foreground',
                                                )}
                                            >
                                                <span>
                                                    {option.label}
                                                    <span className="block text-[10px] text-muted-foreground">
                                                        {option.description}
                                                    </span>
                                                </span>
                                                {selected ? (
                                                    <CheckIcon
                                                        className="size-4 shrink-0 text-primary"
                                                        aria-hidden="true"
                                                    />
                                                ) : null}
                                            </button>
                                        );
                                    })}
                                    <div className="my-1 border-t border-border" />
                                    <button
                                        type="button"
                                        role="menuitem"
                                        onClick={() => {
                                            setMenuOpen(false);
                                            setSessionOpen(true);
                                        }}
                                        className="flex w-full items-center gap-2 px-2 py-1.5 text-left text-[13px] hover:bg-muted"
                                    >
                                        Session details &amp; scopes
                                    </button>
                                    {session?.user_id ? (
                                        <button
                                            type="button"
                                            role="menuitem"
                                            onClick={() => {
                                                setMenuOpen(false);
                                                void logout();
                                            }}
                                            className="flex w-full items-center gap-2 px-2 py-1.5 text-left text-[13px] text-on-destructive-tint hover:bg-muted"
                                        >
                                            <SignOutIcon className="size-4" aria-hidden="true" />
                                            Sign out
                                        </button>
                                    ) : null}
                                </div>
                            ) : null}
                        </div>
                    </div>
                </header>

                <main id="main-content" className="mx-auto w-full min-w-0 max-w-[1440px] flex-1 p-4 sm:p-6">
                    {children}
                </main>
            </div>

            <CommandPalette open={commandOpen} onOpenChange={changeCommandOpen} />

            <Dialog open={sessionOpen} onOpenChange={changeSessionOpen}>
                <DialogContent>
                    <DialogHeader>
                        <DialogTitle>Session</DialogTitle>
                        <DialogDescription>
                            Signed in to the self-hosted console. Roles and scopes are re-read on every request; the
                            permission preview can only reduce capabilities.
                        </DialogDescription>
                    </DialogHeader>
                    <dl className="grid grid-cols-1 gap-3 text-sm sm:grid-cols-2">
                        <div className="flex flex-col gap-0.5">
                            <dt className="text-xs tracking-wide text-muted-foreground uppercase">Operator</dt>
                            <dd className="font-medium">{displayName}</dd>
                        </div>
                        <div className="flex flex-col gap-0.5">
                            <dt className="text-xs tracking-wide text-muted-foreground uppercase">Role</dt>
                            <dd className="font-medium uppercase">{session?.role ?? '—'}</dd>
                        </div>
                        {previewRole ? (
                            <div className="flex flex-col gap-0.5 sm:col-span-2">
                                <dt className="text-xs tracking-wide text-muted-foreground uppercase">Preview</dt>
                                <dd className="font-medium">
                                    {typeof session?.preview_label === 'string'
                                        ? session.preview_label
                                        : (previewRole ?? '')}{' '}
                                    <button
                                        type="button"
                                        className="ml-2 text-xs text-on-primary-tint underline-offset-4 hover:underline"
                                        onClick={() => setPreviewRole(null)}
                                    >
                                        Clear preview
                                    </button>
                                </dd>
                            </div>
                        ) : null}
                        <div className="flex flex-col gap-0.5 sm:col-span-2">
                            <dt className="text-xs tracking-wide text-muted-foreground uppercase">Email</dt>
                            <dd className="font-mono text-xs">{session?.email ?? 'API session (no email)'}</dd>
                        </div>
                        <div className="flex flex-col gap-1 sm:col-span-2">
                            <dt className="text-xs tracking-wide text-muted-foreground uppercase">Scopes</dt>
                            <dd className="flex flex-wrap gap-1.5">
                                {(session?.scopes ?? []).map((scope) => (
                                    <span
                                        key={scope}
                                        className="border border-border px-1.5 py-0.5 font-mono text-[10px]"
                                    >
                                        {scope}
                                    </span>
                                ))}
                            </dd>
                        </div>
                    </dl>
                    <DialogFooter>
                        <Button type="button" variant="outline" onClick={() => changeSessionOpen(false)}>
                            Close
                        </Button>
                        {session?.user_id ? (
                            <Button type="button" variant="destructive" onClick={() => void logout()}>
                                <SignOutIcon data-icon="inline-start" aria-hidden="true" />
                                Sign out
                            </Button>
                        ) : null}
                    </DialogFooter>
                </DialogContent>
            </Dialog>
        </div>
    );
}
