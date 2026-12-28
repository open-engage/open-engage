import * as React from 'react';

import { Link, router, usePage } from '@inertiajs/react';
import {
    GaugeIcon,
    ListIcon,
    PaperPlaneTiltIcon,
    ScrollIcon,
    ShieldCheckIcon,
    SignOutIcon,
    SquaresFourIcon,
    StackIcon,
    TreeStructureIcon,
    UploadSimpleIcon,
    UsersIcon,
    WebhooksLogoIcon,
} from '@phosphor-icons/react';

import { cn } from '../lib/utils';
import type { SessionInfo } from '../lib/types';
import { toast } from '../lib/toast';
import { Button } from '../components/ui/button';
import { Sheet, SheetContent, SheetHeader, SheetTitle, SheetTrigger } from '../components/ui/sheet';

const NAV = [
    { label: 'Overview', href: '/', icon: SquaresFourIcon },
    { label: 'Profiles', href: '/profiles', icon: UsersIcon },
    { label: 'Segments', href: '/segments', icon: StackIcon },
    { label: 'Journeys', href: '/journeys', icon: TreeStructureIcon },
    { label: 'Sends', href: '/sends', icon: PaperPlaneTiltIcon },
    { label: 'Destinations', href: '/destinations', icon: WebhooksLogoIcon },
    { label: 'Privacy', href: '/privacy', icon: ShieldCheckIcon },
    { label: 'Imports', href: '/imports', icon: UploadSimpleIcon },
    { label: 'Usage', href: '/usage', icon: GaugeIcon },
    { label: 'Audit', href: '/audit', icon: ScrollIcon },
] as const;

function useSession(): SessionInfo | undefined {
    const page = usePage();
    return (page.props as unknown as { session?: SessionInfo }).session;
}

/** Map the canonical /console/* page URLs onto the short nav hrefs. */
function navPath(urlPath: string): string {
    if (urlPath === '/console/overview') return '/';
    if (urlPath === '/console/settings') return '/usage';
    if (urlPath === '/console/settings/audit') return '/audit';
    if (urlPath.startsWith('/console/')) return urlPath.slice('/console'.length);
    return urlPath;
}

function NavLinks({ onNavigate }: { onNavigate?: () => void }) {
    const page = usePage();
    const path = navPath(page.url.split('?')[0]);
    return (
        <nav aria-label="Dashboard" className="flex flex-col gap-1">
            {NAV.map((item) => {
                const active =
                    item.href === '/' ? path === '/' : path === item.href || path.startsWith(`${item.href}/`);
                const Icon = item.icon;
                return (
                    <Link
                        key={item.href}
                        href={item.href}
                        aria-current={active ? 'page' : undefined}
                        onClick={onNavigate}
                        className={cn(
                            'flex items-center gap-3 px-3 py-2 text-xs font-semibold tracking-wider uppercase transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring',
                            active
                                ? 'bg-sidebar-accent text-sidebar-accent-foreground'
                                : 'text-muted-foreground hover:bg-sidebar-accent hover:text-sidebar-accent-foreground',
                        )}
                    >
                        <Icon className="size-4" aria-hidden="true" />
                        {item.label}
                    </Link>
                );
            })}
        </nav>
    );
}

function SessionFooter() {
    const session = useSession();
    if (!session) {
        return null;
    }
    const logout = async () => {
        try {
            await fetch('/console/logout', {
                method: 'POST',
                headers: session.csrf ? { 'X-CSRF-Token': session.csrf } : {},
                credentials: 'same-origin',
            });
        } catch {
            // The server-side session expires on its own; still leave the page.
        }
        toast.success('Signed out.');
        router.visit('/');
    };
    return (
        <div className="border-t p-4">
            <p className="truncate text-sm font-medium">{session.display_name ?? session.email ?? 'API key'}</p>
            <p className="truncate text-xs text-muted-foreground">
                {session.email ? `${session.email} · ` : ''}
                {session.role ?? (session.scopes.length ? session.scopes.join(', ') : 'signed in')}
            </p>
            {session.user_id ? (
                <Button variant="ghost" size="sm" className="mt-2 -ml-3" onClick={logout}>
                    <SignOutIcon data-icon="inline-start" aria-hidden="true" />
                    Sign out
                </Button>
            ) : null}
        </div>
    );
}

export default function DashboardLayout({ children }: { children: React.ReactNode }) {
    const page = usePage();
    const [mobileOpen, setMobileOpen] = React.useState(false);

    React.useEffect(() => {
        document.getElementById('page-heading')?.focus({ preventScroll: true });
    }, [page.url]);

    return (
        <div className="min-h-screen bg-background text-foreground md:grid md:grid-cols-[16rem_1fr]">
            <a
                href="#main-content"
                className="sr-only focus:not-sr-only focus:absolute focus:left-4 focus:top-4 focus:z-50 focus:rounded-md focus:bg-primary focus:px-3 focus:py-2 focus:text-sm focus:text-primary-foreground"
            >
                Skip to main content
            </a>

            <aside className="sticky top-0 hidden h-screen flex-col border-r border-sidebar-border bg-sidebar text-sidebar-foreground md:flex">
                <div className="border-b border-sidebar-border px-4 py-5">
                    <Link href="/" className="font-heading text-base font-semibold tracking-wider uppercase">
                        Open-Engage
                    </Link>
                    <p className="mt-0.5 text-xs text-muted-foreground">Console</p>
                </div>
                <div className="flex-1 overflow-y-auto p-3">
                    <NavLinks />
                </div>
                <SessionFooter />
            </aside>

            <div className="flex min-w-0 flex-col">
                <header className="sticky top-0 z-40 flex items-center gap-3 border-b bg-background/95 px-4 py-3 md:hidden">
                    <Sheet open={mobileOpen} onOpenChange={setMobileOpen}>
                        <SheetTrigger
                            render={
                                <Button variant="outline" size="icon-sm" aria-label="Open navigation" />
                            }
                        >
                            <ListIcon />
                        </SheetTrigger>
                        <SheetContent side="left" className="flex flex-col p-0">
                            <SheetHeader className="border-b px-4 py-4 text-left">
                                <SheetTitle>Open-Engage</SheetTitle>
                            </SheetHeader>
                            <div className="flex-1 overflow-y-auto p-3">
                                <NavLinks onNavigate={() => setMobileOpen(false)} />
                            </div>
                            <SessionFooter />
                        </SheetContent>
                    </Sheet>
                    <Link href="/" className="font-heading font-semibold tracking-wider uppercase">
                        Open-Engage
                    </Link>
                </header>

                <main id="main-content" className="mx-auto w-full max-w-6xl flex-1 px-4 py-6 sm:px-6">
                    {children}
                </main>
            </div>

        </div>
    );
}
