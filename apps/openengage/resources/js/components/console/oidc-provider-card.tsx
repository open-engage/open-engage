import * as React from 'react';

import { apiPost } from '../../lib/api';
import type { ApiErrorInfo } from '../../lib/api';
import type { IdentityProviderRow } from '../../lib/consoleAdmin';
import { toast } from '../../lib/toast';
import { Field } from '../forms';
import { Badge } from '../ui/badge';
import { Button } from '../ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../ui/card';
import { Input } from '../ui/input';
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '../ui/select';

interface OidcProviderCardProps {
    providers: IdentityProviderRow[];
    isOwner: boolean;
    csrf: string | null;
    onSaved: () => void;
    onError: (error: ApiErrorInfo) => void;
}

export function OidcProviderCard({ providers, isOwner, csrf, onSaved, onError }: OidcProviderCardProps) {
    const [providerId, setProviderId] = React.useState<string | null>(null);
    const [name, setName] = React.useState('');
    const [issuer, setIssuer] = React.useState('');
    const [clientId, setClientId] = React.useState('');
    const [clientSecret, setClientSecret] = React.useState('');
    const [status, setStatus] = React.useState('disabled');
    const [busy, setBusy] = React.useState(false);

    const resetForm = () => {
        setProviderId(null);
        setName('');
        setIssuer('');
        setClientId('');
        setClientSecret('');
        setStatus('disabled');
    };

    const startEdit = (provider: IdentityProviderRow) => {
        setProviderId(provider.provider_id ?? null);
        setName(provider.name ?? '');
        setIssuer(provider.issuer ?? '');
        setClientId(provider.client_id ?? '');
        setClientSecret('');
        setStatus(provider.status === 'enabled' ? 'enabled' : 'disabled');
    };

    const submit = async (event: React.FormEvent) => {
        event.preventDefault();
        setBusy(true);
        const result = await apiPost(
            '/console/identity-providers',
            {
                provider_id: providerId ?? undefined,
                name: name.trim() || 'OIDC',
                issuer: issuer.trim(),
                client_id: clientId.trim(),
                client_secret: clientSecret.trim() || null,
                status,
            },
            { csrf, quiet: true },
        );
        setBusy(false);
        if (result.ok) {
            toast.success(providerId ? 'OIDC provider updated.' : 'OIDC provider saved.');
            resetForm();
            onSaved();
        } else if (result.error) {
            onError(result.error);
        }
    };

    return (
        <Card>
            <CardHeader>
                <CardTitle>OIDC provider configuration</CardTitle>
                <CardDescription>
                    Local account sign-in remains available for break-glass owner recovery. OIDC secrets are encrypted
                    at rest and never returned to the browser.
                </CardDescription>
            </CardHeader>
            <CardContent>
                {providers.length > 0 ? (
                    <ul className="mb-3 flex flex-col divide-y divide-border border border-border text-[12px]">
                        {providers.map((provider, index) => (
                            <li
                                key={provider.provider_id ?? `${provider.issuer ?? 'provider'}-${index}`}
                                className="flex flex-wrap items-center justify-between gap-2 p-2"
                            >
                                <span className="flex min-w-0 flex-wrap items-baseline gap-x-2 gap-y-0.5">
                                    <span className="font-medium text-foreground">{provider.name ?? 'OIDC'}</span>
                                    <span className="font-mono break-all">{provider.issuer}</span>
                                    {provider.client_id ? (
                                        <span className="font-mono text-muted-foreground">{provider.client_id}</span>
                                    ) : null}
                                </span>
                                <span className="flex shrink-0 items-center gap-2">
                                    <Badge variant={provider.status === 'enabled' ? 'default' : 'secondary'}>
                                        {provider.status ?? 'disabled'}
                                    </Badge>
                                    {isOwner ? (
                                        <Button
                                            type="button"
                                            variant="outline"
                                            size="xs"
                                            onClick={() => startEdit(provider)}
                                        >
                                            Edit
                                        </Button>
                                    ) : null}
                                </span>
                            </li>
                        ))}
                    </ul>
                ) : (
                    <p className="mb-3 text-[12px] text-muted-foreground">
                        No OIDC provider configured; local owner recovery remains enabled.
                    </p>
                )}
                {isOwner ? (
                    <form onSubmit={(event) => void submit(event)} className="flex flex-col gap-3">
                        <div className="flex flex-col gap-2 lg:flex-row lg:items-end">
                            <Field label="Name" htmlFor="oidc-name" className="min-w-0 lg:basis-36">
                                <Input
                                    id="oidc-name"
                                    value={name}
                                    onChange={(event) => setName(event.target.value)}
                                    placeholder="OIDC"
                                    autoComplete="off"
                                    className="w-full"
                                />
                            </Field>
                            <Field label="Issuer" htmlFor="oidc-issuer" className="min-w-0 lg:flex-[2] lg:basis-56">
                                <Input
                                    id="oidc-issuer"
                                    value={issuer}
                                    onChange={(event) => setIssuer(event.target.value)}
                                    placeholder="https://idp.example.com"
                                    autoComplete="off"
                                    required
                                    className="w-full"
                                />
                            </Field>
                            <Field label="Client ID" htmlFor="oidc-client-id" className="min-w-0 lg:basis-40">
                                <Input
                                    id="oidc-client-id"
                                    value={clientId}
                                    onChange={(event) => setClientId(event.target.value)}
                                    placeholder="client_id"
                                    autoComplete="off"
                                    required
                                    className="w-full"
                                />
                            </Field>
                            <Field
                                label="Client secret"
                                htmlFor="oidc-client-secret"
                                hint={providerId ? 'Leave blank to keep the stored secret.' : undefined}
                                className="min-w-0 lg:basis-44"
                            >
                                <Input
                                    id="oidc-client-secret"
                                    type="password"
                                    value={clientSecret}
                                    onChange={(event) => setClientSecret(event.target.value)}
                                    placeholder="client secret"
                                    autoComplete="off"
                                    className="w-full"
                                />
                            </Field>
                            <Field label="Status" htmlFor="oidc-status" className="min-w-0 lg:basis-32">
                                <Select id="oidc-status" value={status} onValueChange={(value) => setStatus(value ?? '')}>
                                    <SelectTrigger className="w-full">
                                        <SelectValue />
                                    </SelectTrigger>
                                    <SelectContent>
                                        <SelectItem value="disabled">disabled</SelectItem>
                                        <SelectItem value="enabled">enabled</SelectItem>
                                    </SelectContent>
                                </Select>
                            </Field>
                        </div>
                        <div className="flex flex-wrap items-center gap-2">
                            <Button
                                type="submit"
                                size="sm"
                                variant="outline"
                                disabled={busy || !issuer.trim() || !clientId.trim()}
                            >
                                {busy ? 'Saving…' : providerId ? 'Update OIDC provider' : 'Save OIDC provider'}
                            </Button>
                            {providerId ? (
                                <Button type="button" size="sm" variant="ghost" disabled={busy} onClick={resetForm}>
                                    Cancel edit
                                </Button>
                            ) : null}
                        </div>
                    </form>
                ) : null}
            </CardContent>
        </Card>
    );
}
