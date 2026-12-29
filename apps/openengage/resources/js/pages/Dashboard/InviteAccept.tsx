import * as React from 'react';

import { Head } from '@inertiajs/react';

import { Button } from '../../components/ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../../components/ui/card';
import { Input } from '../../components/ui/input';
import { Label } from '../../components/ui/label';

interface InvitationPreview {
    email?: string;
    display_name?: string | null;
    role?: string;
    expires_at?: string | null;
    accepted?: boolean;
    revoked?: boolean;
}

export default function InviteAccept() {
    const [token] = React.useState(() => new URLSearchParams(window.location.search).get('token') ?? '');
    const [preview, setPreview] = React.useState<InvitationPreview | null>(null);
    const [previewError, setPreviewError] = React.useState<string | null>(null);
    const [password, setPassword] = React.useState('');
    const [confirmPassword, setConfirmPassword] = React.useState('');
    const [error, setError] = React.useState<string | null>(null);
    const [busy, setBusy] = React.useState(false);
    const [done, setDone] = React.useState(false);

    React.useEffect(() => {
        let cancelled = false;
        if (!token) {
            setPreviewError('This invitation link is missing its token.');
            return;
        }
        fetch(`/console/invitations/accept?token=${encodeURIComponent(token)}`, {
            credentials: 'same-origin',
            headers: { Accept: 'application/json' },
        })
            .then(async (response) => {
                const data = (await response.json().catch(() => null)) as InvitationPreview & {
                    detail?: string;
                } | null;
                if (cancelled) return;
                if (!response.ok) {
                    setPreviewError(data?.detail ?? 'This invitation could not be found.');
                    return;
                }
                setPreview(data);
            })
            .catch(() => {
                if (!cancelled) {
                    setPreviewError('Could not reach the server. Please try again.');
                }
            });
        return () => {
            cancelled = true;
        };
    }, [token]);

    const submit = async (event: React.FormEvent) => {
        event.preventDefault();
        setError(null);
        if (password.length < 12) {
            setError('Password must be at least 12 characters.');
            return;
        }
        if (password !== confirmPassword) {
            setError('Passwords do not match.');
            return;
        }
        setBusy(true);
        try {
            const response = await fetch('/console/invitations/accept', {
                method: 'POST',
                credentials: 'same-origin',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ token, password }),
            });
            const data = (await response.json().catch(() => null)) as { detail?: string } | null;
            if (!response.ok) {
                setError(data?.detail ?? 'This invitation could not be accepted.');
                return;
            }
            setDone(true);
        } catch {
            setError('Could not reach the server. Please try again.');
        } finally {
            setBusy(false);
        }
    };

    const unavailable = preview?.accepted || preview?.revoked;

    return (
        <div className="flex min-h-screen items-center justify-center bg-background p-4">
            <Head title="Accept invitation" />
            <Card className="w-full max-w-sm">
                <CardHeader>
                    <CardTitle>Accept invitation</CardTitle>
                    <CardDescription>
                        {preview
                            ? `Join Open-Engage as ${preview.email ?? 'a console operator'} (${preview.role ?? 'member'}).`
                            : 'Create your console account with a password.'}
                    </CardDescription>
                </CardHeader>
                <CardContent>
                    {done ? (
                        <div className="flex flex-col gap-3 text-sm">
                            <p role="status">Your account has been created. Sign in with your new password.</p>
                            <Button type="button" render={<a href="/console/login" />}>
                                Go to sign in
                            </Button>
                        </div>
                    ) : previewError ? (
                        <p role="alert" className="text-sm text-destructive">
                            {previewError}
                        </p>
                    ) : unavailable ? (
                        <p role="alert" className="text-sm text-destructive">
                            This invitation has already been used or revoked.
                        </p>
                    ) : (
                        <form onSubmit={submit} className="flex flex-col gap-4">
                            {preview?.expires_at ? (
                                <p className="text-xs text-muted-foreground tabular-nums">
                                    Expires {new Date(preview.expires_at).toLocaleString()}
                                </p>
                            ) : null}
                            <div className="flex flex-col gap-2">
                                <Label htmlFor="invite-password">Password</Label>
                                <Input
                                    id="invite-password"
                                    type="password"
                                    autoComplete="new-password"
                                    required
                                    minLength={12}
                                    value={password}
                                    onChange={(event) => setPassword(event.target.value)}
                                />
                                <p className="text-xs text-muted-foreground">At least 12 characters.</p>
                            </div>
                            <div className="flex flex-col gap-2">
                                <Label htmlFor="invite-password-confirm">Confirm password</Label>
                                <Input
                                    id="invite-password-confirm"
                                    type="password"
                                    autoComplete="new-password"
                                    required
                                    minLength={12}
                                    value={confirmPassword}
                                    onChange={(event) => setConfirmPassword(event.target.value)}
                                />
                            </div>
                            {error ? (
                                <p role="alert" className="text-sm text-destructive">
                                    {error}
                                </p>
                            ) : null}
                            <Button type="submit" disabled={busy || !token}>
                                {busy ? 'Creating…' : 'Accept invitation'}
                            </Button>
                        </form>
                    )}
                </CardContent>
            </Card>
        </div>
    );
}
