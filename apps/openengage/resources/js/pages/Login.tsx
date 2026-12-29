import { Head } from '@inertiajs/react';
import { useEffect, useState } from 'react';
import type { FormEvent } from 'react';

import { Button } from '../components/ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../components/ui/card';
import { Input } from '../components/ui/input';
import { Label } from '../components/ui/label';

export default function Login() {
    const [email, setEmail] = useState('');
    const [password, setPassword] = useState('');
    const [mfaCode, setMfaCode] = useState('');
    const [error, setError] = useState<string | null>(null);
    const [busy, setBusy] = useState(false);

    // A deep console page rendered the sign-in screen after the session expired
    // (server answers 401 with the Login page). Point the address bar at the
    // login route so a refresh or back-navigation behaves predictably.
    useEffect(() => {
        const path = window.location.pathname;
        if (path !== '/' && path !== '/console/login') {
            window.history.replaceState(null, '', '/console/login');
        }
    }, []);

    function b64UrlDecode(text: string): Uint8Array {
        const normalized = text.replace(/-/g, '+').replace(/_/g, '/');
        const padded = normalized.padEnd(Math.ceil(normalized.length / 4) * 4, '=');
        const binary = atob(padded);
        return Uint8Array.from(binary, (c) => c.charCodeAt(0));
    }

    function b64UrlEncode(bytes: ArrayBuffer | Uint8Array): string {
        const arr = bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes);
        let binary = '';
        arr.forEach((byte) => {
            binary += String.fromCharCode(byte);
        });
        return btoa(binary).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
    }

    async function submitWithSecurityKey() {
        setBusy(true);
        setError(null);
        try {
            if (!window.PublicKeyCredential || !navigator.credentials?.get) {
                setError('Security keys are not available in this browser.');
                return;
            }
            const challengeResponse = await fetch('/console/mfa/webauthn/login/challenge', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ email }),
            });
            const challengeData = (await challengeResponse.json().catch(() => null)) as {
                challenge?: string;
                challenge_token?: string;
                rp?: { id?: string };
                detail?: string;
            } | null;
            if (!challengeResponse.ok || !challengeData?.challenge) {
                setError(challengeData?.detail ?? 'Could not start security-key sign-in.');
                return;
            }
            const assertion = (await navigator.credentials.get({
                publicKey: {
                    challenge: b64UrlDecode(challengeData.challenge),
                    rpId: challengeData.rp?.id ?? window.location.hostname,
                    userVerification: 'preferred',
                    timeout: 60000,
                } as PublicKeyCredentialRequestOptions,
            })) as PublicKeyCredential | null;
            if (!assertion) {
                setError('Security-key sign-in was cancelled.');
                return;
            }
            const response = assertion.response as AuthenticatorAssertionResponse;
            const loginResponse = await fetch('/console/mfa/webauthn/login', {
                method: 'POST',
                credentials: 'same-origin',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    email,
                    credential_id: b64UrlEncode(assertion.rawId),
                    authenticator_data: b64UrlEncode(response.authenticatorData),
                    client_data_json: b64UrlEncode(response.clientDataJSON),
                    signature: b64UrlEncode(response.signature),
                    challenge_token: challengeData.challenge_token ?? '',
                }),
            });
            if (!loginResponse.ok) {
                const data = (await loginResponse.json().catch(() => null)) as { detail?: string } | null;
                setError(data?.detail ?? 'Security-key sign-in failed.');
                return;
            }
            window.location.href = '/';
        } catch {
            setError('Security-key sign-in was cancelled or failed.');
        } finally {
            setBusy(false);
        }
    }

    async function submit(event: FormEvent) {
        event.preventDefault();
        setBusy(true);
        setError(null);
        try {
            const body = new URLSearchParams({ email, password });
            const code = mfaCode.trim();
            if (code) {
                // 6-digit codes are TOTP; longer codes are recovery codes.
                if (/^\d{6}$/.test(code)) {
                    body.set('mfa_code', code);
                } else {
                    body.set('recovery_code', code);
                }
            }
            const response = await fetch('/console/login', {
                method: 'POST',
                headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
                body,
            });
            if (!response.ok) {
                const data = (await response.json().catch(() => null)) as { detail?: string } | null;
                setError(data?.detail ?? 'Invalid email or password.');
                return;
            }
            window.location.href = '/';
        } catch {
            setError('Could not reach the server. Please try again.');
        } finally {
            setBusy(false);
        }
    }

    return (
        <div className="flex min-h-screen items-center justify-center bg-background p-4">
            <Head title="Sign in" />
            <Card className="w-full max-w-sm">
                <CardHeader>
                    <CardTitle>Open-Engage</CardTitle>
                    <CardDescription>Sign in to the console</CardDescription>
                </CardHeader>
                <CardContent>
                    <form onSubmit={submit} className="flex flex-col gap-4">
                        <div className="flex flex-col gap-2">
                            <Label htmlFor="email">Email</Label>
                            <Input
                                id="email"
                                type="email"
                                autoComplete="email"
                                required
                                value={email}
                                onChange={(event) => setEmail(event.target.value)}
                            />
                        </div>
                        <div className="flex flex-col gap-2">
                            <Label htmlFor="password">Password</Label>
                            <Input
                                id="password"
                                type="password"
                                autoComplete="current-password"
                                required
                                value={password}
                                onChange={(event) => setPassword(event.target.value)}
                            />
                        </div>
                        <div className="flex flex-col gap-2">
                            <Label htmlFor="mfa-code">MFA code (if enabled)</Label>
                            <Input
                                id="mfa-code"
                                type="text"
                                autoComplete="one-time-code"
                                value={mfaCode}
                                onChange={(event) => setMfaCode(event.target.value)}
                                placeholder="6-digit code or recovery code"
                                className="font-mono"
                            />
                        </div>
                        {error && (
                            <p role="alert" className="text-sm text-destructive">
                                {error}
                            </p>
                        )}
                        <Button type="submit" disabled={busy}>
                            {busy ? 'Signing in…' : 'Sign in'}
                        </Button>
                        <Button
                            type="button"
                            variant="outline"
                            disabled={busy || !email.trim()}
                            onClick={() => void submitWithSecurityKey()}
                        >
                            Use security key
                        </Button>
                    </form>
                </CardContent>
            </Card>
        </div>
    );
}
