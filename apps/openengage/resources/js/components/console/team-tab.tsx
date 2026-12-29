import * as React from 'react';

import { PlusIcon } from '@phosphor-icons/react';

import { apiPost } from '../../lib/api';
import type { ApiErrorInfo } from '../../lib/api';
import { generatePassword, ROLE_OPTIONS } from '../../lib/consoleAdmin';
import { toast } from '../../lib/toast';
import type { SessionInfo, TeamMember } from '../../lib/types';
import { ConfirmDialog } from '../confirm-dialog';
import { Field, ProblemAlert, fieldMessage } from '../forms';
import { Badge } from '../ui/badge';
import { Button } from '../ui/button';
import { Card, CardAction, CardContent, CardDescription, CardHeader, CardTitle } from '../ui/card';
import { Checkbox } from '../ui/checkbox';
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '../ui/dialog';
import { Field as FieldRoot, FieldDescription, FieldLabel } from '../ui/field';
import { Input } from '../ui/input';
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '../ui/select';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../ui/table';
import { CopyButton, EmptyState, StatusBadge, Ts } from '../shared';

export interface InvitationRow {
    invitation_id: string;
    email: string;
    display_name?: string | null;
    role: string;
    status: string;
    expires_at?: string | null;
    accepted_at?: string | null;
    created_at?: string | null;
    [key: string]: unknown;
}

interface TeamTabProps {
    team: TeamMember[];
    invitations?: InvitationRow[];
    session?: SessionInfo;
    csrf: string | null;
    isOwner: boolean;
    onChanged: () => void;
}

function mfaLabel(member: TeamMember): { label: string; pending: boolean } {
    const method = member.mfa?.method;
    if (member.mfa?.webauthn_count && member.mfa.webauthn_count > 0) {
        return { label: 'WebAuthn', pending: false };
    }
    if (member.mfa?.totp_enabled) {
        return { label: 'TOTP', pending: false };
    }
    if (method === 'WebAuthn' || method === 'TOTP') {
        return { label: method, pending: false };
    }
    return { label: 'MFA Pending', pending: true };
}

function lastActiveLabel(value?: string | null): string {
    if (!value) {
        return '—';
    }
    const then = new Date(value).getTime();
    if (!Number.isFinite(then)) {
        return value;
    }
    const mins = Math.max(0, Math.floor((Date.now() - then) / 60000));
    if (mins < 1) {
        return 'Active now';
    }
    if (mins < 60) {
        return `${mins}m ago`;
    }
    const hours = Math.floor(mins / 60);
    if (hours < 24) {
        return `${hours}h ago`;
    }
    const days = Math.floor(hours / 24);
    return days === 1 ? 'Yesterday' : `${days}d ago`;
}

function base64Url(bytes: ArrayBuffer | Uint8Array): string {
    const arr = bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes);
    let binary = '';
    arr.forEach((byte) => {
        binary += String.fromCharCode(byte);
    });
    return btoa(binary).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}

type StatusAction = { member: TeamMember; mode: 'disable' | 'enable' };

function memberLabel(member: TeamMember): string {
    return member.display_name ?? member.email;
}

export function TeamTab({ team, invitations = [], session, csrf, isOwner, onChanged }: TeamTabProps) {
    const [createOpen, setCreateOpen] = React.useState(false);
    const [displayName, setDisplayName] = React.useState('');
    const [email, setEmail] = React.useState('');
    const [role, setRole] = React.useState('member');
    const [password, setPassword] = React.useState('');
    const [confirmPassword, setConfirmPassword] = React.useState('');
    const [showPassword, setShowPassword] = React.useState(false);
    const [createError, setCreateError] = React.useState<ApiErrorInfo | null>(null);
    const [createBusy, setCreateBusy] = React.useState(false);

    const [statusAction, setStatusAction] = React.useState<StatusAction | null>(null);
    const [statusError, setStatusError] = React.useState<string | null>(null);
    const [statusBusy, setStatusBusy] = React.useState(false);

    const [inviteOpen, setInviteOpen] = React.useState(false);
    const [inviteEmail, setInviteEmail] = React.useState('');
    const [inviteName, setInviteName] = React.useState('');
    const [inviteRole, setInviteRole] = React.useState('growth');
    const [inviteHours, setInviteHours] = React.useState('72');
    const [inviteBusy, setInviteBusy] = React.useState(false);
    const [inviteError, setInviteError] = React.useState<ApiErrorInfo | null>(null);
    const [inviteResult, setInviteResult] = React.useState<{
        token: string;
        accept_url: string;
        expires_at?: string | null;
    } | null>(null);
    const [revokeTarget, setRevokeTarget] = React.useState<InvitationRow | null>(null);
    const [revokeBusy, setRevokeBusy] = React.useState(false);
    const [revokeError, setRevokeError] = React.useState<string | null>(null);

    const [mfaBusy, setMfaBusy] = React.useState(false);
    const [mfaError, setMfaError] = React.useState<ApiErrorInfo | null>(null);
    const [enrollResult, setEnrollResult] = React.useState<{
        secret: string;
        otpauth_uri: string;
        recovery_codes: string[];
    } | null>(null);
    const [verifyCode, setVerifyCode] = React.useState('');
    const [recoverCode, setRecoverCode] = React.useState('');

    const roleHint = ROLE_OPTIONS.find((option) => option.value === role)?.hint;

    const openCreate = () => {
        setDisplayName('');
        setEmail('');
        setRole('member');
        setPassword('');
        setConfirmPassword('');
        setShowPassword(false);
        setCreateError(null);
        setCreateOpen(true);
    };

    const submitCreate = async (event: React.FormEvent) => {
        event.preventDefault();
        setCreateError(null);
        if (!email.trim()) {
            setCreateError({ detail: 'Email is required.', code: 'invalid_payload' });
            return;
        }
        if (password.length < 12) {
            setCreateError({ detail: 'Password must be at least 12 characters.', code: 'invalid_payload' });
            return;
        }
        if (password !== confirmPassword) {
            setCreateError({ detail: 'Passwords do not match.', code: 'invalid_payload' });
            return;
        }
        setCreateBusy(true);
        const result = await apiPost<{ user_id: string }>(
            '/console/users',
            {
                email: email.trim(),
                display_name: displayName.trim() || null,
                role,
                password,
            },
            { csrf, quiet: true },
        );
        setCreateBusy(false);
        if (result.ok) {
            toast.success('User created.');
            setCreateOpen(false);
            onChanged();
        } else {
            setCreateError(result.error);
        }
    };

    const submitInvite = async (event: React.FormEvent) => {
        event.preventDefault();
        setInviteError(null);
        setInviteResult(null);
        if (!inviteEmail.trim()) {
            setInviteError({ detail: 'Email is required.', code: 'invalid_payload' });
            return;
        }
        setInviteBusy(true);
        const result = await apiPost<{ token: string; accept_url: string; expires_at?: string | null }>(
            '/console/invitations',
            {
                email: inviteEmail.trim(),
                display_name: inviteName.trim() || null,
                role: inviteRole,
                expires_in_hours: Number.parseInt(inviteHours, 10) || 72,
            },
            { csrf, quiet: true },
        );
        setInviteBusy(false);
        if (result.ok) {
            setInviteResult(result.data);
            toast.success('Invitation created.');
            onChanged();
        } else {
            setInviteError(result.error);
        }
    };

    const confirmRevokeInvitation = async () => {
        if (!revokeTarget) {
            return;
        }
        setRevokeBusy(true);
        setRevokeError(null);
        const result = await apiPost(
            `/console/invitations/${revokeTarget.invitation_id}/revoke`,
            {},
            { csrf, quiet: true },
        );
        setRevokeBusy(false);
        if (result.ok) {
            toast.success('Invitation revoked.');
            setRevokeTarget(null);
            onChanged();
        } else {
            setRevokeError(result.error?.detail ?? 'The invitation could not be revoked.');
        }
    };

    const enrollTotp = async () => {
        setMfaBusy(true);
        setMfaError(null);
        const result = await apiPost<{ secret: string; otpauth_uri: string; recovery_codes: string[] }>(
            '/console/mfa/enroll',
            {},
            { csrf, quiet: true },
        );
        setMfaBusy(false);
        if (result.ok) {
            setEnrollResult(result.data);
        } else {
            setMfaError(result.error);
        }
    };

    const verifyTotp = async (event: React.FormEvent) => {
        event.preventDefault();
        setMfaBusy(true);
        setMfaError(null);
        const result = await apiPost('/console/mfa/verify', { code: verifyCode.trim() }, { csrf, quiet: true });
        setMfaBusy(false);
        if (result.ok) {
            toast.success('TOTP enabled.');
            setVerifyCode('');
            onChanged();
        } else {
            setMfaError(result.error);
        }
    };

    const recoverMfa = async (event: React.FormEvent) => {
        event.preventDefault();
        setMfaBusy(true);
        setMfaError(null);
        const result = await apiPost(
            '/console/mfa/recover',
            { recovery_code: recoverCode.trim() },
            { csrf, quiet: true },
        );
        setMfaBusy(false);
        if (result.ok) {
            toast.success('Recovery code accepted.');
            setRecoverCode('');
            onChanged();
        } else {
            setMfaError(result.error);
        }
    };

    const registerWebAuthn = async () => {
        setMfaBusy(true);
        setMfaError(null);
        try {
            if (!window.PublicKeyCredential || !navigator.credentials?.create) {
                throw new Error('WebAuthn is not available in this browser or context.');
            }
            const challengeResult = await apiPost<{
                challenge: string;
                challenge_token?: string;
                rp?: { id?: string; name?: string };
            }>('/console/mfa/webauthn/challenge', {}, { csrf, quiet: true });
            if (!challengeResult.ok || !challengeResult.data) {
                throw new Error(challengeResult.error?.detail ?? 'Could not start WebAuthn registration.');
            }
            const challengeData = challengeResult.data;
            const challengeText = challengeData.challenge;
            const challengeBytes = Uint8Array.from(atob(challengeText.replace(/-/g, '+').replace(/_/g, '/')), (c) =>
                c.charCodeAt(0),
            );
            const userId =
                session?.user_id ?? team.find((member) => member.user_id === session?.user_id)?.user_id ?? '';
            const credential = (await navigator.credentials.create({
                publicKey: {
                    challenge: challengeBytes,
                    rp: {
                        name: challengeData.rp?.name ?? 'Open-Engage',
                        id: challengeData.rp?.id ?? window.location.hostname,
                    },
                    user: {
                        id: new TextEncoder().encode(userId || 'operator'),
                        name: session?.email ?? 'operator',
                        displayName: session?.display_name ?? session?.email ?? 'operator',
                    },
                    pubKeyCredParams: [{ type: 'public-key', alg: -7 }],
                    timeout: 60000,
                    attestation: 'none',
                } as PublicKeyCredentialCreationOptions,
            })) as PublicKeyCredential | null;
            if (!credential) {
                throw new Error('WebAuthn registration was cancelled.');
            }
            const response = credential.response as AuthenticatorAttestationResponse;
            const result = await apiPost(
                '/console/mfa/webauthn/register',
                {
                    credential_id: base64Url(credential.rawId),
                    authenticator_data: base64Url(response.getAuthenticatorData()),
                    client_data_json: base64Url(response.clientDataJSON),
                    challenge_token: challengeData.challenge_token ?? '',
                    name: 'Security key',
                    transports: [],
                },
                { csrf, quiet: true },
            );
            if (!result.ok) {
                setMfaError(result.error);
                return;
            }
            toast.success('Security key registered.');
            onChanged();
        } catch (error) {
            setMfaError({
                detail: error instanceof Error ? error.message : 'WebAuthn registration failed.',
                code: 'invalid_payload',
            });
        } finally {
            setMfaBusy(false);
        }
    };

    const changeInlineRole = async (member: TeamMember, role: string) => {
        if (role === (member.role ?? 'member')) {
            return;
        }
        const result = await apiPost(`/console/users/${member.user_id}/role`, { role }, { csrf, quiet: true });
        if (result.ok) {
            toast.success('Role updated.');
        } else {
            toast.error(result.error?.detail ?? 'The role could not be updated.');
        }
        onChanged();
    };

    const confirmStatusAction = async () => {
        if (!statusAction) {
            return;
        }
        setStatusBusy(true);
        setStatusError(null);
        const { member, mode } = statusAction;
        const result = await apiPost(
            `/console/users/${member.user_id}/${mode === 'disable' ? 'disable' : 'enable'}`,
            {},
            { csrf, quiet: true },
        );
        setStatusBusy(false);
        if (result.ok) {
            toast.success(mode === 'disable' ? 'User disabled.' : 'User enabled.');
            setStatusAction(null);
            onChanged();
        } else {
            setStatusError(result.error?.detail ?? 'The action could not be completed.');
        }
    };

    const selfId = session?.user_id;
    const actionMember = statusAction?.member;
    const activeOwnerCount = team.filter((member) => member.role === 'owner' && member.status === 'active').length;
    const isLastActiveOwner = (member: TeamMember) =>
        member.role === 'owner' && member.status === 'active' && activeOwnerCount === 1;

    return (
        <>
            <Card>
                <CardHeader className="max-lg:flex max-lg:flex-col">
                    <CardTitle>{isOwner ? `Team members (${team.length})` : 'Your account'}</CardTitle>
                    <CardDescription>
                        {isOwner ? 'Manage access and review sign-in methods. Keep at least one active owner.'
                            : 'Review your sign-in methods and account status.'}
                    </CardDescription>
                    <CardAction className="max-lg:mt-2">
                        {isOwner ? (
                            <div className="flex flex-wrap items-center gap-1.5">
                                <Button type="button" size="sm" onClick={openCreate} variant="outline">
                                    <PlusIcon data-icon="inline-start" aria-hidden="true" />
                                    New member
                                </Button>
                                <Button
                                    type="button"
                                    size="sm"
                                    onClick={() => {
                                        setInviteEmail('');
                                        setInviteName('');
                                        setInviteRole('growth');
                                        setInviteHours('72');
                                        setInviteError(null);
                                        setInviteResult(null);
                                        setInviteOpen(true);
                                    }}
                                >
                                    <PlusIcon data-icon="inline-start" aria-hidden="true" />
                                    Invite Member
                                </Button>
                            </div>
                        ) : (
                            <Badge variant="outline">Owner only</Badge>
                        )}
                    </CardAction>
                </CardHeader>
                <CardContent>
                    {!isOwner ? (
                        <p className="mb-4 border border-border bg-muted/30 px-3 py-2 text-xs text-muted-foreground">
                            Only owners can create users, change roles, or disable accounts.
                        </p>
                    ) : null}
                    {team.length === 0 ? (
                        <EmptyState
                            title="No console users"
                            message="Create the first console user to grant dashboard access."
                        />
                    ) : (
                        <Table>
                            <caption className="sr-only">Team members</caption>
                            <TableHeader>
                                <TableRow>
                                    <TableHead scope="col">Operator</TableHead>
                                    <TableHead scope="col">Assigned Role</TableHead>
                                    <TableHead scope="col">MFA</TableHead>
                                    <TableHead scope="col" className="text-right">
                                        Last Active
                                    </TableHead>
                                    {isOwner ? (
                                        <TableHead scope="col">
                                            <span className="sr-only">Actions</span>
                                        </TableHead>
                                    ) : null}
                                </TableRow>
                            </TableHeader>
                            <TableBody>
                                {team.map((member) => (
                                    <TableRow key={member.user_id}>
                                        <TableCell>
                                            <div className="flex flex-wrap items-center gap-1.5">
                                                <p className="text-xs font-semibold">{memberLabel(member)}</p>
                                                {member.user_id === selfId ? (
                                                    <Badge variant="outline">You</Badge>
                                                ) : null}
                                                {member.status !== 'active' ? (
                                                    <StatusBadge value={member.status} />
                                                ) : null}
                                            </div>
                                            <p className="font-mono text-[11px] text-muted-foreground">
                                                {member.email}
                                            </p>
                                        </TableCell>
                                        <TableCell>
                                            {isOwner && member.user_id !== selfId ? (
                                                <Select value={member.role ?? 'member'} onValueChange={(value) =>
                                                        void changeInlineRole(member, value ?? '')
                                                    }
                                                    items={Object.fromEntries(ROLE_OPTIONS.map((option) => [option.value, option.label]))}>
                                                    <SelectTrigger aria-label={`Role for ${memberLabel(member)}`} className="h-8 w-40 max-w-full">
                                                        <SelectValue />
                                                    </SelectTrigger>
                                                    <SelectContent>
                                                        {ROLE_OPTIONS.map((option) => (
                                                            <SelectItem key={option.value} value={option.value}>
                                                                {option.label}
                                                            </SelectItem>
                                                        ))}
                                                    </SelectContent>
                                                </Select>
                                            ) : member.role ? (
                                                <Badge variant={member.role === 'owner' ? 'default' : 'secondary'}>
                                                    {ROLE_OPTIONS.find((option) => option.value === member.role)
                                                        ?.label ?? member.role}
                                                </Badge>
                                            ) : (
                                                <span className="text-xs text-muted-foreground">—</span>
                                            )}
                                        </TableCell>
                                        <TableCell>
                                            {(() => {
                                                const mfa = mfaLabel(member);
                                                return (
                                                    <Badge
                                                        variant="outline"
                                                        className={
                                                            mfa.pending
                                                                ? 'border-warning/40 bg-warning-tint text-on-warning-tint'
                                                                : 'border-success/40 bg-success-tint text-on-success-tint'
                                                        }
                                                    >
                                                        {mfa.label}
                                                    </Badge>
                                                );
                                            })()}
                                        </TableCell>
                                        <TableCell className="text-right whitespace-nowrap tabular-nums">
                                            {lastActiveLabel(member.last_login_at)}
                                            <span className="sr-only">
                                                <Ts value={member.last_login_at} />
                                            </span>
                                        </TableCell>
                                        {isOwner ? (
                                            <TableCell>
                                                <div className="flex flex-wrap justify-end gap-1.5">
                                                    {member.status === 'active' ? (
                                                        <Button
                                                            type="button"
                                                            variant="outline"
                                                            size="xs"
                                                            disabled={isLastActiveOwner(member)}
                                                            title={
                                                                isLastActiveOwner(member)
                                                                    ? 'The last active owner cannot be disabled.'
                                                                    : undefined
                                                            }
                                                            aria-label={
                                                                isLastActiveOwner(member)
                                                                    ? `Disable ${memberLabel(member)} (unavailable: last active owner)`
                                                                    : `Disable ${memberLabel(member)}`
                                                            }
                                                            onClick={() => {
                                                                setStatusError(null);
                                                                setStatusAction({ member, mode: 'disable' });
                                                            }}
                                                        >
                                                            Disable
                                                        </Button>
                                                    ) : (
                                                        <Button
                                                            type="button"
                                                            variant="outline"
                                                            size="xs"
                                                            onClick={() => {
                                                                setStatusError(null);
                                                                setStatusAction({ member, mode: 'enable' });
                                                            }}
                                                        >
                                                            Enable
                                                        </Button>
                                                    )}
                                                </div>
                                            </TableCell>
                                        ) : null}
                                    </TableRow>
                                ))}
                            </TableBody>
                        </Table>
                    )}
                </CardContent>
            </Card>

            {invitations.length > 0 ? (
                <Card>
                    <CardHeader>
                        <CardTitle>Invitations ({invitations.length})</CardTitle>
                        <CardDescription>
                            Single-use, expiring invitations. The accept link is shown once at creation.
                        </CardDescription>
                    </CardHeader>
                    <CardContent>
                        <Table>
                            <caption className="sr-only">Invitations</caption>
                            <TableHeader>
                                <TableRow>
                                    <TableHead scope="col">Email</TableHead>
                                    <TableHead scope="col">Role</TableHead>
                                    <TableHead scope="col">Status</TableHead>
                                    <TableHead scope="col">Expires</TableHead>
                                    {isOwner ? (
                                        <TableHead scope="col">
                                            <span className="sr-only">Actions</span>
                                        </TableHead>
                                    ) : null}
                                </TableRow>
                            </TableHeader>
                            <TableBody>
                                {invitations.map((invitation) => (
                                    <TableRow key={invitation.invitation_id}>
                                        <TableCell>
                                            <p className="text-xs font-semibold">
                                                {invitation.display_name ?? invitation.email}
                                            </p>
                                            <p className="font-mono text-[11px] text-muted-foreground">
                                                {invitation.email}
                                            </p>
                                        </TableCell>
                                        <TableCell>
                                            <Badge variant="secondary">{invitation.role}</Badge>
                                        </TableCell>
                                        <TableCell>
                                            <StatusBadge value={invitation.status} />
                                        </TableCell>
                                        <TableCell>
                                            <Ts value={invitation.expires_at} />
                                        </TableCell>
                                        {isOwner ? (
                                            <TableCell>
                                                {invitation.status === 'pending' ? (
                                                    <div className="flex justify-end">
                                                        <Button
                                                            type="button"
                                                            variant="outline"
                                                            size="xs"
                                                            aria-label={`Revoke invitation for ${invitation.email}`}
                                                            onClick={() => {
                                                                setRevokeError(null);
                                                                setRevokeTarget(invitation);
                                                            }}
                                                        >
                                                            Revoke
                                                        </Button>
                                                    </div>
                                                ) : null}
                                            </TableCell>
                                        ) : null}
                                    </TableRow>
                                ))}
                            </TableBody>
                        </Table>
                    </CardContent>
                </Card>
            ) : null}

            {selfId ? (
                <Card>
                    <CardHeader>
                        <CardTitle>Your MFA</CardTitle>
                        <CardDescription>
                            Enroll a TOTP authenticator or a hardware security key (WebAuthn) for this account. Recovery
                            codes are shown once at enrollment.
                        </CardDescription>
                    </CardHeader>
                    <CardContent className="flex flex-col gap-4">
                        <ProblemAlert error={mfaError} />
                        <div className="flex flex-wrap items-center gap-2">
                            <Button type="button" size="sm" disabled={mfaBusy} onClick={() => void enrollTotp()}>
                                {mfaBusy ? 'Working…' : 'Enroll TOTP'}
                            </Button>
                            <Button
                                type="button"
                                size="sm"
                                variant="outline"
                                disabled={mfaBusy}
                                onClick={() => void registerWebAuthn()}
                            >
                                Register security key
                            </Button>
                        </div>
                        {enrollResult ? (
                            <div className="flex flex-col gap-3 border border-border p-3 text-xs">
                                <p>
                                    <span className="font-semibold">TOTP secret: </span>
                                    <code className="font-mono break-all">{enrollResult.secret}</code>{' '}
                                    <CopyButton value={enrollResult.secret} label="Copy secret" />
                                </p>
                                <p className="break-all">
                                    <span className="font-semibold">otpauth URI: </span>
                                    <code className="font-mono">{enrollResult.otpauth_uri}</code>
                                </p>
                                <div>
                                    <p className="mb-1 flex items-center gap-2 font-semibold">
                                        Recovery codes (shown once)
                                        <CopyButton value={enrollResult.recovery_codes.join('\n')} label="Copy codes" />
                                    </p>
                                    <ul className="flex flex-wrap gap-1.5">
                                        {enrollResult.recovery_codes.map((code) => (
                                            <li key={code}>
                                                <code className="border border-border px-1.5 py-0.5 font-mono text-[11px]">
                                                    {code}
                                                </code>
                                            </li>
                                        ))}
                                    </ul>
                                </div>
                            </div>
                        ) : null}
                        <form onSubmit={verifyTotp} className="flex flex-wrap items-end gap-2">
                            <Field
                                label="TOTP code"
                                htmlFor="mfa-verify-code"
                                hint="6-digit code from your authenticator."
                            >
                                <Input
                                    id="mfa-verify-code"
                                    value={verifyCode}
                                    onChange={(event) => setVerifyCode(event.target.value)}
                                    inputMode="numeric"
                                    autoComplete="one-time-code"
                                    className="w-40 font-mono"
                                />
                            </Field>
                            <Button type="submit" size="sm" variant="outline" disabled={mfaBusy || !verifyCode.trim()}>
                                Verify &amp; enable TOTP
                            </Button>
                        </form>
                        <form onSubmit={recoverMfa} className="flex flex-wrap items-end gap-2">
                            <Field label="Recovery code" htmlFor="mfa-recovery-code" hint="Single-use recovery code.">
                                <Input
                                    id="mfa-recovery-code"
                                    value={recoverCode}
                                    onChange={(event) => setRecoverCode(event.target.value)}
                                    className="w-56 font-mono"
                                />
                            </Field>
                            <Button type="submit" size="sm" variant="ghost" disabled={mfaBusy || !recoverCode.trim()}>
                                Use recovery code
                            </Button>
                        </form>
                    </CardContent>
                </Card>
            ) : null}

            <Dialog
                open={inviteOpen}
                onOpenChange={(open) => {
                    setInviteOpen(open);
                    if (!open) {
                        setInviteResult(null);
                    }
                }}
            >
                <DialogContent className="sm:max-w-lg">
                    <DialogHeader>
                        <DialogTitle>Invite Member</DialogTitle>
                        <DialogDescription>
                            Sends a single-use invitation that expires after the chosen window. The accept link is shown
                            once — copy it before closing.
                        </DialogDescription>
                    </DialogHeader>
                    {inviteResult ? (
                        <div className="flex flex-col gap-3 text-xs">
                            <p className="border border-border p-3">
                                <span className="font-semibold">Accept link (shown once): </span>
                                <code className="font-mono break-all">{inviteResult.accept_url}</code>
                            </p>
                            <p>
                                <span className="font-semibold">Token: </span>
                                <code className="font-mono break-all">{inviteResult.token}</code>
                            </p>
                            {inviteResult.expires_at ? (
                                <p className="text-muted-foreground">
                                    Expires <Ts value={inviteResult.expires_at} />
                                </p>
                            ) : null}
                            <div className="flex items-center gap-2">
                                <CopyButton value={inviteResult.accept_url} label="Copy accept link" />
                                <Button type="button" onClick={() => setInviteOpen(false)}>
                                    Done
                                </Button>
                            </div>
                        </div>
                    ) : (
                        <form onSubmit={submitInvite} className="flex flex-col gap-4">
                            <Field label="Display name (optional)" htmlFor="invite-display-name">
                                <Input
                                    id="invite-display-name"
                                    value={inviteName}
                                    onChange={(event) => setInviteName(event.target.value)}
                                    maxLength={200}
                                    autoComplete="off"
                                />
                            </Field>
                            <Field label="Email" htmlFor="invite-email" error={fieldMessage(inviteError, 'email')}>
                                <Input
                                    id="invite-email"
                                    type="email"
                                    value={inviteEmail}
                                    onChange={(event) => setInviteEmail(event.target.value)}
                                    required
                                    autoComplete="off"
                                />
                            </Field>
                            <Field
                                label="Role"
                                htmlFor="invite-role"
                                hint={ROLE_OPTIONS.find((option) => option.value === inviteRole)?.hint}
                                error={fieldMessage(inviteError, 'role')}
                            >
                                <Select id="invite-role" value={inviteRole} onValueChange={(value) => setInviteRole(value ?? '')}
                                    items={Object.fromEntries(ROLE_OPTIONS.map((option) => [option.value, option.label]))}>
                                    <SelectTrigger className="w-full">
                                        <SelectValue />
                                    </SelectTrigger>
                                    <SelectContent>
                                        {ROLE_OPTIONS.map((option) => (
                                            <SelectItem key={option.value} value={option.value}>
                                                {option.label}
                                            </SelectItem>
                                        ))}
                                    </SelectContent>
                                </Select>
                            </Field>
                            <Field
                                label="Expires in (hours)"
                                htmlFor="invite-hours"
                                hint="Between 1 and 720 hours; default 72."
                            >
                                <Input
                                    id="invite-hours"
                                    type="number"
                                    min={1}
                                    max={720}
                                    value={inviteHours}
                                    onChange={(event) => setInviteHours(event.target.value)}
                                    className="w-32 tabular-nums"
                                />
                            </Field>
                            <ProblemAlert error={inviteError} />
                            <DialogFooter>
                                <Button
                                    type="button"
                                    variant="outline"
                                    onClick={() => setInviteOpen(false)}
                                    disabled={inviteBusy}
                                >
                                    Cancel
                                </Button>
                                <Button type="submit" disabled={inviteBusy || !inviteEmail.trim()}>
                                    {inviteBusy ? 'Creating…' : 'Create invitation'}
                                </Button>
                            </DialogFooter>
                        </form>
                    )}
                </DialogContent>
            </Dialog>

            <Dialog open={createOpen} onOpenChange={setCreateOpen}>
                <DialogContent className="sm:max-w-lg">
                    <DialogHeader>
                        <DialogTitle>New team member</DialogTitle>
                        <DialogDescription>
                            Create a console account and assign its role. Share the initial password over a secure
                            channel; it is hashed with Argon2id and never shown again.
                        </DialogDescription>
                    </DialogHeader>
                    <form onSubmit={submitCreate} className="flex flex-col gap-4">
                        <Field
                            label="Display name (optional)"
                            htmlFor="member-display-name"
                            error={fieldMessage(createError, 'display_name')}
                        >
                            <Input
                                id="member-display-name"
                                value={displayName}
                                onChange={(event) => setDisplayName(event.target.value)}
                                maxLength={200}
                                autoComplete="off"
                            />
                        </Field>
                        <Field label="Email" htmlFor="member-email" error={fieldMessage(createError, 'email')}>
                            <Input
                                id="member-email"
                                type="email"
                                value={email}
                                onChange={(event) => setEmail(event.target.value)}
                                required
                                autoComplete="off"
                            />
                        </Field>
                        <Field
                            label="Role"
                            htmlFor="member-role"
                            hint={roleHint}
                            error={fieldMessage(createError, 'role')}
                        >
                            <Select id="member-role" value={role} onValueChange={(value) => setRole(value ?? '')}
                                items={Object.fromEntries(ROLE_OPTIONS.map((option) => [option.value, option.label]))}>
                                <SelectTrigger className="w-full">
                                    <SelectValue />
                                </SelectTrigger>
                                <SelectContent>
                                    {ROLE_OPTIONS.map((option) => (
                                        <SelectItem key={option.value} value={option.value}>
                                            {option.label}
                                        </SelectItem>
                                    ))}
                                </SelectContent>
                            </Select>
                        </Field>
                        <div className="flex flex-col gap-3 border border-border p-3">
                            <div className="flex items-center justify-between gap-2">
                                <p className="text-xs font-semibold tracking-wide text-muted-foreground uppercase">
                                    Initial password
                                </p>
                                <div className="flex items-center gap-1.5">
                                    <Button
                                        type="button"
                                        variant="outline"
                                        size="xs"
                                        onClick={() => {
                                            const generated = generatePassword();
                                            setPassword(generated);
                                            setConfirmPassword(generated);
                                            setShowPassword(true);
                                        }}
                                    >
                                        Generate
                                    </Button>
                                    {password ? <CopyButton value={password} label="Copy" /> : null}
                                </div>
                            </div>
                            <Field
                                label="Password"
                                htmlFor="member-password"
                                hint="At least 12 characters."
                                error={fieldMessage(createError, 'password')}
                            >
                                <Input
                                    id="member-password"
                                    type={showPassword ? 'text' : 'password'}
                                    value={password}
                                    onChange={(event) => setPassword(event.target.value)}
                                    autoComplete="new-password"
                                    minLength={12}
                                    required
                                    className="font-mono text-xs"
                                />
                            </Field>
                            <Field
                                label="Confirm password"
                                htmlFor="member-password-confirm"
                                error={
                                    password !== confirmPassword && confirmPassword ? 'Passwords do not match.' : null
                                }
                            >
                                <Input
                                    id="member-password-confirm"
                                    type={showPassword ? 'text' : 'password'}
                                    value={confirmPassword}
                                    onChange={(event) => setConfirmPassword(event.target.value)}
                                    autoComplete="new-password"
                                    minLength={12}
                                    required
                                    className="font-mono text-xs"
                                />
                            </Field>
                            <FieldRoot orientation="horizontal" className="items-center gap-2">
                                <Checkbox
                                    id="member-show-password"
                                    checked={showPassword}
                                    onCheckedChange={(checked) => setShowPassword(checked === true)}
                                />
                                <FieldLabel htmlFor="member-show-password">Show password</FieldLabel>
                            </FieldRoot>
                            <FieldDescription>
                                Generated passwords use 24 characters from an unambiguous alphabet.
                            </FieldDescription>
                        </div>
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
                                    createBusy || !email.trim() || password.length < 12 || password !== confirmPassword
                                }
                            >
                                {createBusy ? 'Creating…' : 'Create user'}
                            </Button>
                        </DialogFooter>
                    </form>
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
                title="Revoke invitation?"
                description={
                    revokeTarget ? (
                        <>
                            The invitation for <strong>{revokeTarget.email}</strong> ({revokeTarget.role}) will stop
                            working immediately. This cannot be undone.
                        </>
                    ) : null
                }
                confirmLabel="Revoke invitation"
                busy={revokeBusy}
                error={revokeError}
                onConfirm={() => void confirmRevokeInvitation()}
            />

            <ConfirmDialog
                open={statusAction !== null}
                onOpenChange={(open) => {
                    if (!open) {
                        setStatusAction(null);
                        setStatusError(null);
                    }
                }}
                title={statusAction?.mode === 'disable' ? 'Disable user?' : 'Enable user?'}
                description={
                    actionMember ? (
                        statusAction?.mode === 'disable' ? (
                            <>
                                <strong>{memberLabel(actionMember)}</strong> ({actionMember.email}) will be signed out
                                and cannot sign in or use API keys they created until re-enabled.
                                {actionMember.user_id === selfId ? (
                                    <span className="mt-2 block font-semibold text-destructive">
                                        This is your own account — you will lose console access on the next request.
                                    </span>
                                ) : null}
                            </>
                        ) : (
                            <>
                                <strong>{memberLabel(actionMember)}</strong> ({actionMember.email}) will be able to sign
                                in and use the console again with the role{' '}
                                <code className="font-mono text-xs">{actionMember.role ?? 'member'}</code>.
                            </>
                        )
                    ) : null
                }
                confirmLabel={statusAction?.mode === 'disable' ? 'Disable user' : 'Enable user'}
                confirmVariant={statusAction?.mode === 'disable' ? 'destructive' : 'default'}
                busy={statusBusy}
                error={statusError}
                onConfirm={() => void confirmStatusAction()}
            />
        </>
    );
}
