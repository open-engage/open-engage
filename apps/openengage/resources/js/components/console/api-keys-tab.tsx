import * as React from 'react';

import { PlusIcon, WarningIcon } from '@phosphor-icons/react';

import { apiPost } from '../../lib/api';
import type { ApiErrorInfo } from '../../lib/api';
import { ALL_SCOPES, allowedScopesForRole, keepAllowedScopes, SCOPE_META } from '../../lib/consoleAdmin';
import type { ScopeName } from '../../lib/consoleAdmin';
import { toast } from '../../lib/toast';
import type { ApiKeyPolicy, ApiKeyRecord, CreatedApiKeyResult, SessionInfo, TeamMember } from '../../lib/types';
import { ConfirmDialog } from '../confirm-dialog';
import { Field, ProblemAlert, fieldMessage } from '../forms';
import { Alert, AlertDescription, AlertTitle } from '../ui/alert';
import { Badge } from '../ui/badge';
import { Button } from '../ui/button';
import { Card, CardAction, CardContent, CardDescription, CardHeader, CardTitle } from '../ui/card';
import { Checkbox } from '../ui/checkbox';
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '../ui/dialog';
import { Field as FieldRoot, FieldDescription, FieldLabel, FieldLegend, FieldSet } from '../ui/field';
import { Input } from '../ui/input';
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '../ui/select';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../ui/table';
import { CopyButton, DefinitionList, EmptyState, StatusBadge, Ts } from '../shared';

interface ApiKeysTabProps {
    apiKeys: ApiKeyRecord[];
    team: TeamMember[];
    session?: SessionInfo;
    csrf: string | null;
    isOwner: boolean;
    policy: ApiKeyPolicy;
    onChanged: () => void;
}

interface SecretState {
    kind: 'created' | 'rotated';
    result: CreatedApiKeyResult;
}

function ownerLabel(member: TeamMember): string {
    return member.display_name ?? member.email;
}

export function ApiKeysTab({ apiKeys, team, session, csrf, isOwner, policy, onChanged }: ApiKeysTabProps) {
    const activeTeam = React.useMemo(() => team.filter((member) => member.status === 'active'), [team]);

    const [createOpen, setCreateOpen] = React.useState(false);
    const [name, setName] = React.useState('');
    const [creatorId, setCreatorId] = React.useState('');
    const [scopes, setScopes] = React.useState<string[]>(['read']);
    const [expiresDays, setExpiresDays] = React.useState('90');
    const [createError, setCreateError] = React.useState<ApiErrorInfo | null>(null);
    const [createBusy, setCreateBusy] = React.useState(false);

    const [rotateTarget, setRotateTarget] = React.useState<ApiKeyRecord | null>(null);
    const [graceHours, setGraceHours] = React.useState('24');
    const [rotateError, setRotateError] = React.useState<ApiErrorInfo | null>(null);
    const [rotateBusy, setRotateBusy] = React.useState(false);

    const [revokeTarget, setRevokeTarget] = React.useState<ApiKeyRecord | null>(null);
    const [revokeError, setRevokeError] = React.useState<string | null>(null);
    const [revokeBusy, setRevokeBusy] = React.useState(false);

    const [secret, setSecret] = React.useState<SecretState | null>(null);

    const selectedOwner = activeTeam.find((member) => member.user_id === creatorId);
    const ownerRole = selectedOwner?.role ?? null;
    const allowedScopes = allowedScopesForRole(ownerRole);

    const openCreate = () => {
        setName('');
        setCreatorId(
            activeTeam.find((member) => member.user_id === session?.user_id)?.user_id ??
                activeTeam.find((member) => member.role === 'owner')?.user_id ??
                activeTeam[0]?.user_id ??
                '',
        );
        setScopes(['read']);
        setExpiresDays(String(policy.default_ttl_days));
        setCreateError(null);
        setCreateOpen(true);
    };

    const toggleScope = (scope: string, checked: boolean) => {
        setScopes((current) => {
            if (checked) {
                return current.includes(scope) ? current : [...current, scope];
            }
            return current.filter((entry) => entry !== scope);
        });
    };

    const changeOwner = (nextId: string) => {
        setCreatorId(nextId);
        const nextOwner = activeTeam.find((member) => member.user_id === nextId);
        const nextAllowed = keepAllowedScopes(scopes, nextOwner?.role ?? null);
        setScopes(nextAllowed);
    };

    const submitCreate = async (event: React.FormEvent) => {
        event.preventDefault();
        setCreateError(null);
        if (!name.trim()) {
            setCreateError({ detail: 'Name is required.', code: 'invalid_payload' });
            return;
        }
        if (scopes.length === 0) {
            setCreateError({ detail: 'Select at least one scope.', code: 'invalid_payload' });
            return;
        }
        let days: number | undefined;
        if (expiresDays.trim()) {
            days = Number(expiresDays);
            if (!Number.isInteger(days) || days < 1 || days > policy.max_ttl_days) {
                setCreateError({
                    detail: `Expiry must be a whole number between 1 and ${policy.max_ttl_days} days.`,
                    code: 'invalid_payload',
                });
                return;
            }
        }
        setCreateBusy(true);
        const result = await apiPost<CreatedApiKeyResult>(
            '/console/api-keys',
            {
                name: name.trim(),
                scopes,
                expires_in_days: days,
                creator_user_id: creatorId || undefined,
            },
            { csrf, quiet: true },
        );
        setCreateBusy(false);
        if (result.ok && result.data) {
            setCreateOpen(false);
            setSecret({ kind: 'created', result: result.data });
            toast.success('API key created. Copy the secret now.');
        } else {
            setCreateError(result.error);
        }
    };

    const openRotate = (key: ApiKeyRecord) => {
        setRotateTarget(key);
        setGraceHours(String(policy.default_grace_hours));
        setRotateError(null);
    };

    const submitRotate = async (event: React.FormEvent) => {
        event.preventDefault();
        if (!rotateTarget) {
            return;
        }
        setRotateError(null);
        let hours: number | undefined;
        if (graceHours.trim()) {
            hours = Number(graceHours);
            if (!Number.isInteger(hours) || hours < 1 || hours > policy.max_grace_hours) {
                setRotateError({
                    detail: `Grace period must be a whole number between 1 and ${policy.max_grace_hours} hours.`,
                    code: 'invalid_payload',
                });
                return;
            }
        }
        setRotateBusy(true);
        const result = await apiPost<CreatedApiKeyResult>(
            `/console/api-keys/${rotateTarget.api_key_id}/rotate`,
            { grace_hours: hours },
            { csrf, quiet: true },
        );
        setRotateBusy(false);
        if (result.ok && result.data) {
            setRotateTarget(null);
            setSecret({ kind: 'rotated', result: result.data });
            toast.success('API key rotated. Copy the new secret now.');
        } else {
            setRotateError(result.error);
        }
    };

    const confirmRevoke = async () => {
        if (!revokeTarget) {
            return;
        }
        setRevokeBusy(true);
        setRevokeError(null);
        const result = await apiPost(`/console/api-keys/${revokeTarget.api_key_id}/revoke`, {}, { csrf, quiet: true });
        setRevokeBusy(false);
        if (result.ok) {
            toast.success('API key revoked.');
            setRevokeTarget(null);
            onChanged();
        } else {
            setRevokeError(result.error?.detail ?? 'The API key could not be revoked.');
        }
    };

    const closeSecret = () => {
        setSecret(null);
        onChanged();
    };

    return (
        <>
            <Card>
                <CardHeader>
                    <CardTitle>Scoped API keys ({apiKeys.length})</CardTitle>
                    <CardDescription>
                        Secrets are shown once at creation and hashed at rest. Rotate with a grace window or revoke
                        immediately; every change is audit-logged.
                    </CardDescription>
                    <CardAction>
                        {isOwner ? (
                            <Button type="button" size="sm" onClick={openCreate}>
                                <PlusIcon data-icon="inline-start" aria-hidden="true" />
                                Create API key
                            </Button>
                        ) : (
                            <Badge variant="outline">Owner only</Badge>
                        )}
                    </CardAction>
                </CardHeader>
                <CardContent className="flex flex-col gap-4">
                    {!isOwner ? (
                        <p className="border border-border bg-muted/30 px-3 py-2 text-xs text-muted-foreground">
                            Only owners can create, rotate, or revoke API keys.
                        </p>
                    ) : null}
                    {apiKeys.length === 0 ? (
                        <EmptyState
                            title="No API keys"
                            message={
                                isOwner
                                    ? 'Create an API key to authenticate ingestion or API clients.'
                                    : 'No API keys have been created yet. Ask an owner to create one.'
                            }
                        />
                    ) : (
                        <Table>
                            <caption className="sr-only">API keys</caption>
                            <TableHeader>
                                <TableRow>
                                    <TableHead scope="col">Name</TableHead>
                                    <TableHead scope="col">Owner</TableHead>
                                    <TableHead scope="col">Prefix</TableHead>
                                    <TableHead scope="col">Scopes</TableHead>
                                    <TableHead scope="col">Status</TableHead>
                                    <TableHead scope="col">Expires</TableHead>
                                    <TableHead scope="col">Last used</TableHead>
                                    {isOwner ? (
                                        <TableHead scope="col">
                                            <span className="sr-only">Actions</span>
                                        </TableHead>
                                    ) : null}
                                </TableRow>
                            </TableHeader>
                            <TableBody>
                                {apiKeys.map((key) => {
                                    const status = key.effective_status ?? key.status;
                                    return (
                                        <TableRow key={key.api_key_id}>
                                            <TableCell>
                                                <p className="text-xs font-semibold">{key.name}</p>
                                                <p className="mt-0.5 font-mono text-[10px] text-muted-foreground">
                                                    {key.api_key_id}
                                                </p>
                                            </TableCell>
                                            <TableCell>
                                                {key.created_by_email || key.created_by_display_name ? (
                                                    <>
                                                        <p className="text-xs">
                                                            {key.created_by_display_name ?? key.created_by_email}
                                                        </p>
                                                        <p className="flex items-center gap-1.5 font-mono text-[10px] text-muted-foreground">
                                                            {key.created_by_display_name && key.created_by_email
                                                                ? key.created_by_email
                                                                : (key.created_by_role ?? '')}
                                                        </p>
                                                    </>
                                                ) : (
                                                    <span className="text-xs text-muted-foreground">—</span>
                                                )}
                                            </TableCell>
                                            <TableCell className="font-mono text-xs">{key.key_prefix}…</TableCell>
                                            <TableCell>
                                                <div className="flex flex-wrap gap-1">
                                                    {key.scopes.map((scope) => (
                                                        <span
                                                            key={scope}
                                                            className="bg-muted px-1.5 py-0.5 font-mono text-[10px]"
                                                        >
                                                            {scope}
                                                        </span>
                                                    ))}
                                                </div>
                                            </TableCell>
                                            <TableCell>
                                                <StatusBadge value={status} />
                                            </TableCell>
                                            <TableCell>
                                                <Ts value={key.expires_at} />
                                            </TableCell>
                                            <TableCell>
                                                <Ts value={key.last_used_at} />
                                            </TableCell>
                                            {isOwner ? (
                                                <TableCell>
                                                    {key.status === 'active' ? (
                                                        <div className="flex flex-wrap justify-end gap-1.5">
                                                            <Button
                                                                type="button"
                                                                variant="outline"
                                                                size="xs"
                                                                onClick={() => openRotate(key)}
                                                            >
                                                                Rotate
                                                            </Button>
                                                            <Button
                                                                type="button"
                                                                variant="outline"
                                                                size="xs"
                                                                onClick={() => {
                                                                    setRevokeError(null);
                                                                    setRevokeTarget(key);
                                                                }}
                                                            >
                                                                Revoke
                                                            </Button>
                                                        </div>
                                                    ) : (
                                                        <span className="block text-right text-xs text-muted-foreground">
                                                            —
                                                        </span>
                                                    )}
                                                </TableCell>
                                            ) : null}
                                        </TableRow>
                                    );
                                })}
                            </TableBody>
                        </Table>
                    )}
                </CardContent>
            </Card>

            <Dialog open={createOpen} onOpenChange={setCreateOpen}>
                <DialogContent className="sm:max-w-xl">
                    <DialogHeader>
                        <DialogTitle>New API key</DialogTitle>
                        <DialogDescription>
                            The key secret is shown once after creation. Its scopes are capped by the selected owner’s
                            role ceiling.
                        </DialogDescription>
                    </DialogHeader>
                    <form onSubmit={submitCreate} className="flex flex-col gap-4">
                        <Field label="Name" htmlFor="api-key-name" error={fieldMessage(createError, 'name')}>
                            <Input
                                id="api-key-name"
                                value={name}
                                onChange={(event) => setName(event.target.value)}
                                placeholder="Warehouse sync"
                                maxLength={200}
                                required
                                autoFocus
                            />
                        </Field>
                        <Field
                            label="Key owner"
                            htmlFor="api-key-owner"
                            hint="The owner determines the effective scope ceiling. Disabling the owner invalidates their keys."
                            error={fieldMessage(createError, 'creator_user_id')}
                        >
                            <Select id="api-key-owner" value={creatorId} onValueChange={(value) => changeOwner(value ?? '')}
                                items={{
                                    "": 'No active users',
                                    ...Object.fromEntries(activeTeam.map((member) => [member.user_id, `${ownerLabel(member)} · ${member.email} (${member.role ?? 'no role'})`])),
                                }}>
                                <SelectTrigger className="w-full">
                                    <SelectValue />
                                </SelectTrigger>
                                <SelectContent>
                                    {activeTeam.length === 0 ? (
                                        <SelectItem value="">No active users</SelectItem>
                                    ) : null}
                                    {activeTeam.map((member) => (
                                        <SelectItem key={member.user_id} value={member.user_id}>
                                            {ownerLabel(member)} · {member.email} ({member.role ?? 'no role'})
                                        </SelectItem>
                                    ))}
                                </SelectContent>
                            </Select>
                        </Field>
                        <FieldSet>
                            <FieldLegend variant="label">Scopes</FieldLegend>
                            <div className="flex flex-col gap-2">
                                {ALL_SCOPES.map((scope) => {
                                    const allowed = allowedScopes.includes(scope);
                                    const checkboxId = `api-key-scope-${scope.replace(':', '-')}`;
                                    return (
                                        <FieldRoot
                                            key={scope}
                                            orientation="horizontal"
                                            className="items-start gap-2.5 border border-border p-2.5"
                                            data-disabled={!allowed ? true : undefined}
                                        >
                                            <Checkbox
                                                id={checkboxId}
                                                checked={scopes.includes(scope)}
                                                disabled={!allowed || createBusy}
                                                onCheckedChange={(checked) => toggleScope(scope, checked === true)}
                                            />
                                            <div className="flex min-w-0 flex-col gap-0.5">
                                                <FieldLabel htmlFor={checkboxId} className="font-mono text-xs">
                                                    {SCOPE_META[scope].label}
                                                </FieldLabel>
                                                <FieldDescription>
                                                    {allowed
                                                        ? SCOPE_META[scope].description
                                                        : `Exceeds the ${ownerRole ?? 'selected'} role ceiling.`}
                                                </FieldDescription>
                                            </div>
                                        </FieldRoot>
                                    );
                                })}
                            </div>
                        </FieldSet>
                        <Field
                            label="Expires in (days)"
                            htmlFor="api-key-expires"
                            hint={`Default ${policy.default_ttl_days} days; maximum ${policy.max_ttl_days}. Keys with a past expiry stop authenticating automatically.`}
                            error={fieldMessage(createError, 'expires_in_days')}
                        >
                            <Input
                                id="api-key-expires"
                                type="number"
                                min={1}
                                max={policy.max_ttl_days}
                                value={expiresDays}
                                onChange={(event) => setExpiresDays(event.target.value)}
                                className="w-32"
                            />
                        </Field>
                        <ProblemAlert error={createError} />
                        <DialogFooter>
                            <Button
                                type="button"
                                variant="outline"
                                onClick={() => setCreateOpen(false)}
                                disabled={createBusy}
                            >
                                Cancel
                            </Button>
                            <Button
                                type="submit"
                                disabled={
                                    createBusy ||
                                    !name.trim() ||
                                    !creatorId ||
                                    scopes.length === 0 ||
                                    scopes.some((scope) => !allowedScopes.includes(scope as ScopeName))
                                }
                            >
                                {createBusy ? 'Creating…' : 'Create API key'}
                            </Button>
                        </DialogFooter>
                    </form>
                </DialogContent>
            </Dialog>

            <Dialog
                open={rotateTarget !== null}
                onOpenChange={(open) => {
                    if (!open) setRotateTarget(null);
                }}
            >
                <DialogContent className="sm:max-w-md">
                    <DialogHeader>
                        <DialogTitle>Rotate API key</DialogTitle>
                        <DialogDescription>
                            Creates a replacement key with the same name, scopes, and owner. The old key{' '}
                            <code className="font-mono text-xs">{rotateTarget?.key_prefix}…</code> expires after the
                            grace window (never later than its existing expiry).
                        </DialogDescription>
                    </DialogHeader>
                    <form onSubmit={submitRotate} className="flex flex-col gap-4">
                        <Field
                            label="Grace period (hours)"
                            htmlFor="api-key-grace"
                            hint={`Default ${policy.default_grace_hours} hours; maximum ${policy.max_grace_hours} hours.`}
                            error={fieldMessage(rotateError, 'grace_hours')}
                        >
                            <Input
                                id="api-key-grace"
                                type="number"
                                min={1}
                                max={policy.max_grace_hours}
                                value={graceHours}
                                onChange={(event) => setGraceHours(event.target.value)}
                                className="w-32"
                            />
                        </Field>
                        <ProblemAlert error={rotateError} />
                        <DialogFooter>
                            <Button
                                type="button"
                                variant="outline"
                                onClick={() => setRotateTarget(null)}
                                disabled={rotateBusy}
                            >
                                Cancel
                            </Button>
                            <Button type="submit" disabled={rotateBusy || !rotateTarget}>
                                {rotateBusy ? 'Rotating…' : 'Rotate key'}
                            </Button>
                        </DialogFooter>
                    </form>
                </DialogContent>
            </Dialog>

            <Dialog
                open={secret !== null}
                onOpenChange={(open) => {
                    if (!open) {
                        closeSecret();
                    }
                }}
            >
                <DialogContent className="sm:max-w-xl">
                    <DialogHeader>
                        <DialogTitle>{secret?.kind === 'created' ? 'API key created' : 'API key rotated'}</DialogTitle>
                        <DialogDescription>
                            Copy the secret now. Only its prefix and hash are stored; the full key cannot be retrieved
                            again.
                        </DialogDescription>
                    </DialogHeader>
                    {secret ? (
                        <div className="flex flex-col gap-4">
                            <Alert>
                                <WarningIcon aria-hidden="true" />
                                <AlertTitle>Secret shown once</AlertTitle>
                                <AlertDescription>
                                    Store this key in your secret manager and share it only with the service that needs
                                    it.
                                </AlertDescription>
                            </Alert>
                            <div className="flex flex-wrap items-center gap-2 border border-border bg-muted/40 p-3">
                                <code className="min-w-0 flex-1 break-all font-mono text-xs">
                                    {secret.result.api_key}
                                </code>
                                <CopyButton value={secret.result.api_key} label="Copy key" />
                            </div>
                            <DefinitionList
                                items={[
                                    ['Name', secret.result.name],
                                    [
                                        'Prefix',
                                        <span key="prefix" className="font-mono text-xs">
                                            {secret.result.key_prefix}…
                                        </span>,
                                    ],
                                    ['Owner', secret.result.created_by_email ?? '—'],
                                    [
                                        'Scopes',
                                        <div key="scopes" className="flex flex-wrap gap-1">
                                            {secret.result.scopes.map((scope) => (
                                                <span
                                                    key={scope}
                                                    className="bg-muted px-1.5 py-0.5 font-mono text-[10px]"
                                                >
                                                    {scope}
                                                </span>
                                            ))}
                                        </div>,
                                    ],
                                    ['Expires', <Ts key="expires" value={secret.result.expires_at} />],
                                    ...(secret.kind === 'rotated'
                                        ? ([
                                              [
                                                  'Previous key valid until',
                                                  secret.result.old_expires_at ? (
                                                      <Ts key="old" value={secret.result.old_expires_at} />
                                                  ) : (
                                                      '—'
                                                  ),
                                              ],
                                          ] as Array<[string, React.ReactNode]>)
                                        : []),
                                ]}
                            />
                        </div>
                    ) : null}
                    <DialogFooter>
                        <Button type="button" onClick={closeSecret}>
                            Done, I copied the key
                        </Button>
                    </DialogFooter>
                </DialogContent>
            </Dialog>

            <ConfirmDialog
                open={revokeTarget !== null}
                onOpenChange={(open) => {
                    if (!open) {
                        setRevokeTarget(null);
                        setRevokeError(null);
                    }
                }}
                title="Revoke API key?"
                description={
                    revokeTarget ? (
                        <>
                            <strong>{revokeTarget.name}</strong> (
                            <code className="font-mono text-xs">{revokeTarget.key_prefix}…</code>) will stop
                            authenticating immediately. Services using it will receive HTTP 401. This cannot be undone.
                        </>
                    ) : null
                }
                confirmLabel="Revoke key"
                busy={revokeBusy}
                error={revokeError}
                onConfirm={() => void confirmRevoke()}
            />
        </>
    );
}
