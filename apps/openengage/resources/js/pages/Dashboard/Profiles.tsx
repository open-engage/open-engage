import * as React from 'react';

import { Head, router } from '@inertiajs/react';
import { MagnifyingGlassIcon } from '@phosphor-icons/react';

import DashboardLayout from '../../layouts/DashboardLayout';
import { Button } from '../../components/ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../../components/ui/card';
import { Input } from '../../components/ui/input';
import { Label } from '../../components/ui/label';
import { PageHeader } from '../../components/shared';

const USER_ID_RE = /^usr_[0-9a-f]{32}$/;

export default function Profiles() {
    const [userId, setUserId] = React.useState('');
    const [error, setError] = React.useState<string | null>(null);

    const submit = (event: React.FormEvent) => {
        event.preventDefault();
        const value = userId.trim();
        if (!USER_ID_RE.test(value)) {
            setError('user_id must look like usr_ followed by 32 lowercase hex characters.');
            return;
        }
        setError(null);
        router.visit(`/profiles/${value}`);
    };

    return (
        <DashboardLayout>
            <Head title="Profiles" />
            <PageHeader
                title="Profiles"
                description="Look up a profile by user_id. There is no profile list endpoint; profiles are addressed directly."
            />
            <Card className="max-w-xl">
                <CardHeader>
                    <CardTitle>Profile lookup</CardTitle>
                    <CardDescription>
                        Enter a <code className="font-mono">user_id</code> (format{' '}
                        <code className="font-mono">usr_…</code>) to open the profile, its events timeline,
                        consents, and sends.
                    </CardDescription>
                </CardHeader>
                <CardContent>
                    <form onSubmit={submit} noValidate>
                        <div className="flex flex-col gap-2 sm:flex-row sm:items-end">
                            <div className="flex-1 space-y-2">
                                <Label htmlFor="profile-user-id">user_id</Label>
                                <Input
                                    id="profile-user-id"
                                    value={userId}
                                    onChange={(event) => setUserId(event.target.value)}
                                    placeholder="usr_0194b2c3d4e5f6a7b8c9d0e1f2a3b4c5"
                                    autoComplete="off"
                                    aria-describedby={error ? 'profile-user-id-error' : undefined}
                                    aria-invalid={error ? true : undefined}
                                />
                            </div>
                            <Button type="submit">
                                <MagnifyingGlassIcon data-icon="inline-start" aria-hidden="true" />
                                Look up
                            </Button>
                        </div>
                        {error ? (
                            <p id="profile-user-id-error" role="alert" className="mt-2 text-sm text-destructive">
                                {error}
                            </p>
                        ) : null}
                    </form>
                </CardContent>
            </Card>
        </DashboardLayout>
    );
}
