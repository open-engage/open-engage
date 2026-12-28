import * as React from 'react';

import { Link, router, usePage } from '@inertiajs/react';
import {
    Gauge,
    Layers,
    LayoutDashboard,
    LogOut,
    Menu,
    ScrollText,
    Send,
    ShieldCheck,
    Upload,
    Users,
    Webhook,
    Workflow,
} from 'lucide-react';
import { toast } from 'sonner';

import { cn } from '../lib/utils';
import type { SessionInfo } from '../lib/types';
import { Button } from '../components/ui/button';
import { Sheet, SheetContent, SheetHeader, SheetTitle, SheetTrigger } from '../components/ui/sheet';
import { Toaster } from '../components/ui/sonner';

const NAV = [
    { label: 'Overview', href: '/', icon: LayoutDashboard },
    { label: 'Profiles', href: '/profiles', icon: Users },
    { label: 'Segments', href: '/segments', icon: Layers },
    { label: 'Journeys', href: '/journeys', icon: Workflow },
    { label: 'Sends', href: '/sends', icon: Send },
    { label: 'Destinations', href: '/destinations', icon: Webhook },
    { label: 'Privacy', href: '/privacy', icon: ShieldCheck },
    { label: 'Imports', href: '/imports', icon: Upload },
    { label: 'Usage', href: '/usage', icon: Gauge },
    { label: 'Audit', href: '/audit', icon: ScrollText },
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
                            'flex items-center gap-3 rounded-md px-3 py-2 text-sm font-medium transition-colors hover:bg-sidebar-accent hover:text-sidebar-accent-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring',
                            active
                                ? 'bg-sidebar-accent text-sidebar-accent-foreground'
                                : 'text-muted-foreground',
                        )}
                    >
                        <Icon className="h-4 w-4" aria-hidden="true" />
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
                <Button variant="ghost" size="sm" className="mt-2 -ml-2 px-2" onClick={logout}>
                    <LogOut className="h-4 w-4" aria-hidden="true" />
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
                <div className="border-b border-sidebar-border px-4 py-4">
                    <Link href="/" className="text-base font-semibold tracking-tight">
                        Open-Engage
                    </Link>
                    <p className="text-xs text-muted-foreground">Console</p>
                </div>
                <div className="flex-1 overflow-y-auto p-3">
                    <NavLinks />
                </div>
                <SessionFooter />
            </aside>

            <div className="flex min-w-0 flex-col">
                <header className="sticky top-0 z-40 flex items-center gap-3 border-b bg-background/95 px-4 py-3 md:hidden">
                    <Sheet open={mobileOpen} onOpenChange={setMobileOpen}>
                        <SheetTrigger asChild>
                            <Button variant="outline" size="icon" aria-label="Open navigation">
                                <Menu className="h-5 w-5" aria-hidden="true" />
                            </Button>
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
                    <Link href="/" className="font-semibold tracking-tight">
                        Open-Engage
                    </Link>
                </header>

                <main id="main-content" className="mx-auto w-full max-w-6xl flex-1 px-4 py-6 sm:px-6">
                    {children}
                </main>
            </div>

            <Toaster />
        </div>
    );
}
