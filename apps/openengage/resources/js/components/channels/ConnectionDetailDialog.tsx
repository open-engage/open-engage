import * as React from 'react';

import { apiDelete, apiGet, apiPatch, apiPost, type ApiErrorInfo } from '../../lib/api';
import {
    connectionCapabilityList,
    connectionIsEnvironment,
    connectionReadOnly,
    connectionStatusCopy,
    publicConfigEntries,
    safeChannelError,
    setupFieldsOf,
} from '../../lib/channels';
import { toast } from '../../lib/toast';
import type {
    ChannelConnection,
    ChannelConnectionDetail,
    ChannelProviderManifest,
    ChannelTestResult,
    SetupFieldSpec,
} from '../../lib/types';
import { ConfirmDialog } from '../confirm-dialog';
import { Field, ProblemAlert } from '../forms';
import { CopyButton, Ts } from '../shared';
import { Button } from '../ui/button';
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '../ui/dialog';
import { Input } from '../ui/input';
import { Textarea } from '../ui/textarea';
import { ProviderLogo } from '../providers/ProviderLogo';
import { ChannelStatusBadge } from './ChannelStatusBadge';

function valueString(value: unknown): string | null {
    if (value === undefined || value === null) return null;
    if (typeof value === 'string') return value;
    if (typeof value === 'number' || typeof value === 'boolean') return String(value);
    return JSON.stringify(value);
}

function fieldDefault(field: SetupFieldSpec, publicConfig: Record<string, unknown>): string {
    return valueString(publicConfig[field.key]) ?? valueString(field.default) ?? '';
}

export function ConnectionDetailDialog({
    connection,
    manifest: manifestHint,
    providerLabel,
    csrf,
    canManage,
    onClose,
    onChanged,
}: {
    connection: ChannelConnection | null;
    manifest?: ChannelProviderManifest | null;
    providerLabel?: string | null;
    csrf: string | null;
    canManage: boolean;
    onClose: () => void;
    onChanged: (connection?: ChannelConnection) => void;
}) {
    const open = connection !== null;
    const [detail, setDetail] = React.useState<ChannelConnectionDetail | null>(null);
    const [loading, setLoading] = React.useState(false);
    const [error, setError] = React.useState<ApiErrorInfo | null>(null);
    const [busy, setBusy] = React.useState<string | null>(null);
    const [message, setMessage] = React.useState<string | null>(null);
    const [actionError, setActionError] = React.useState<ApiErrorInfo | null>(null);
    const [editing, setEditing] = React.useState(false);
    const [editName, setEditName] = React.useState('');
    const [editPublic, setEditPublic] = React.useState<Record<string, string>>({});
    const [editCredentials, setEditCredentials] = React.useState<Record<string, string>>({});
    const [saveError, setSaveError] = React.useState<ApiErrorInfo | null>(null);
    const [deleteOpen, setDeleteOpen] = React.useState(false);
    const [deleteError, setDeleteError] = React.useState<string | null>(null);

    const connectionId = connection?.connection_id ?? null;

    const loadDetail = React.useCallback(async (id: string) => {
        setLoading(true);
        setError(null);
        const res = await apiGet<ChannelConnectionDetail>(`/v1/channels/connections/${encodeURIComponent(id)}`, {
            quiet: true,
        });
        setLoading(false);
        if (!res.ok || !res.data) {
            setError(res.error);
            if (!res.error) setError({ detail: 'Connection details could not be read.' });
            return;
        }
        setDetail(res.data);
    }, []);

    React.useEffect(() => {
        if (!connectionId) {
            setDetail(null);
            setLoading(false);
            setError(null);
            setBusy(null);
            setMessage(null);
            setActionError(null);
            setEditing(false);
            setSaveError(null);
            setDeleteOpen(false);
            setDeleteError(null);
            return;
        }
        setDetail(null);
        setEditing(false);
        setMessage(null);
        setActionError(null);
        setSaveError(null);
        void loadDetail(connectionId);
    }, [connectionId, loadDetail]);

    const current = detail?.connection ?? connection;
    const manifest = detail?.manifest ?? manifestHint ?? null;
    const readOnly = current ? connectionReadOnly(current) : false;
    const envManaged = current ? connectionIsEnvironment(current) : false;
    const statusCopy = current ? connectionStatusCopy(current) : null;
    const fields = setupFieldsOf(manifest);
    const secretFields = fields.filter((field) => field.secret);
    const publicFields = fields.filter((field) => !field.secret);
    const fallbackPublic = current ? publicConfigEntries(current.public_config, manifest, 6) : [];
    const capabilities = connectionCapabilityList(detail?.capabilities ?? manifest?.capabilities);

    const startEdit = () => {
        if (!current) return;
        setEditName(current.name);
        const publicValues: Record<string, string> = {};
        for (const field of publicFields) {
            publicValues[field.key] = fieldDefault(field, current.public_config ?? {});
        }
        setEditPublic(publicValues);
        setEditCredentials({});
        setSaveError(null);
        setEditing(true);
    };

    const testConnection = async () => {
        if (!current) return;
        setBusy('test');
        setMessage(null);
        setActionError(null);
        const res = await apiPost<ChannelTestResult>(
            `/v1/channels/connections/${encodeURIComponent(current.connection_id)}/test`,
            {},
            { csrf, quiet: true },
        );
        setBusy(null);
        if (!res.ok || !res.data) {
            const text = safeChannelError(res.error, 'Connection test failed.');
            setActionError(res.error ?? { detail: text });
            setMessage(`Connection test failed for ${current.name}: ${text}`);
            return;
        }
        const result = res.data;
        const updated = { ...current, ...result.connection };
        setDetail((existing) =>
            existing
                ? { ...existing, connection: updated }
                : {
                      connection: updated,
                      routing: {
                          priority: updated.route_priority,
                          enabled: updated.route_enabled,
                          is_default: updated.route_is_default,
                      },
                      manifest,
                      capabilities: manifest?.capabilities ?? null,
                      callback_url: null,
                  },
        );
        const latency = result.latency_ms != null ? ` (${result.latency_ms} ms)` : '';
        setMessage(
            result.ok
                ? `Connection test passed for ${current.name}${latency}: ${result.detail}`
                : `Connection test failed for ${current.name}${latency}: ${result.detail}`,
        );
        if (result.ok) toast.success('Connection test passed.');
        else toast.error('Connection test failed.');
        onChanged(updated);
    };

    const saveEdit = async () => {
        if (!current) return;
        setBusy('save');
        setSaveError(null);
        const publicConfig: Record<string, unknown> = { ...current.public_config };
        for (const [key, value] of Object.entries(editPublic)) {
            publicConfig[key] = value;
        }
        const credentials: Record<string, string> = {};
        for (const [key, value] of Object.entries(editCredentials)) {
            if (value.trim()) credentials[key] = value;
        }
        const body: Record<string, unknown> = { name: editName.trim() || current.name, public_config: publicConfig };
        if (Object.keys(credentials).length > 0) body.credentials = credentials;
        const res = await apiPatch<ChannelConnectionDetail>(
            `/v1/channels/connections/${encodeURIComponent(current.connection_id)}`,
            body,
            { csrf, quiet: true },
        );
        setBusy(null);
        if (!res.ok || !res.data) {
            setSaveError(res.error);
            if (!res.error) setSaveError({ detail: 'Connection could not be saved.' });
            return;
        }
        setDetail(res.data);
        setEditing(false);
        setMessage(
            Object.keys(credentials).length > 0
                ? 'Connection updated. Credentials changed — run a test connection to verify.'
                : 'Connection updated. Run a test connection to verify.',
        );
        toast.success('Connection updated.');
        onChanged(res.data.connection);
    };

    const toggleEnabled = async () => {
        if (!current) return;
        const action = current.status === 'disabled' ? 'enable' : 'disable';
        setBusy(action);
        setMessage(null);
        setActionError(null);
        const res = await apiPost<ChannelConnectionDetail>(
            `/v1/channels/connections/${encodeURIComponent(current.connection_id)}/${action}`,
            {},
            { csrf, quiet: true },
        );
        setBusy(null);
        if (!res.ok || !res.data) {
            setActionError(res.error);
            if (!res.error) setActionError({ detail: `Connection could not be ${action}d.` });
            return;
        }
        setDetail(res.data);
        toast.success(action === 'disable' ? 'Connection disabled.' : 'Connection enabled.');
        setMessage(action === 'disable' ? 'Connection disabled and removed from routing.' : 'Connection enabled.');
        onChanged(res.data.connection);
    };

    const confirmDelete = async () => {
        if (!current) return;
        setBusy('delete');
        setDeleteError(null);
        const res = await apiDelete(`/v1/channels/connections/${encodeURIComponent(current.connection_id)}`, {
            csrf,
            quiet: true,
        });
        setBusy(null);
        if (!res.ok) {
            setDeleteError(safeChannelError(res.error, 'Connection could not be disconnected.'));
            return;
        }
        toast.success('Connection disconnected.');
        setDeleteOpen(false);
        onChanged();
        onClose();
    };

    return (
        <>
            <Dialog
                open={open}
                onOpenChange={(next) => {
                    if (!next) onClose();
                }}
            >
                <DialogContent
                    className="max-h-[90vh] overflow-y-auto sm:max-w-3xl"
                    aria-busy={busy !== null || loading}
                >
                    <DialogHeader>
                        <div className="flex items-start gap-3 pr-8">
                            {current ? (
                                <ProviderLogo
                                    providerKey={current.provider_key}
                                    name={manifest?.name ?? current.provider_key}
                                    logo={manifest?.logo}
                                    short={manifest?.short}
                                    size="lg"
                                />
                            ) : null}
                            <div className="min-w-0">
                                <DialogTitle className="break-words">{current?.name ?? 'Connection'}</DialogTitle>
                                <DialogDescription className="break-words">
                                    {manifest?.provider_label ||
                                        manifest?.name ||
                                        providerLabel ||
                                        current?.provider_key}
                                    {current ? ` · ${current.connection_id}` : ''}
                                </DialogDescription>
                            </div>
                        </div>
                    </DialogHeader>

                    {loading ? (
                        <p role="status" aria-live="polite" className="text-sm text-muted-foreground">
                            Loading connection details…
                        </p>
                    ) : null}

                    {error ? (
                        <div role="alert" className="space-y-2">
                            <ProblemAlert error={error} />
                            {connectionId ? (
                                <Button
                                    type="button"
                                    size="sm"
                                    variant="outline"
                                    onClick={() => void loadDetail(connectionId)}
                                >
                                    Retry
                                </Button>
                            ) : null}
                        </div>
                    ) : null}

                    {current && statusCopy ? (
                        <div className="space-y-4 text-sm">
                            {envManaged ? (
                                <div
                                    role="note"
                                    className="border border-border bg-info-tint px-3 py-2 text-on-info-tint"
                                >
                                    Managed by deployment environment — this connection is read-only. Update the
                                    environment variables for the deployment to change it.
                                </div>
                            ) : null}

                            <div className="flex flex-wrap items-center gap-2">
                                <ChannelStatusBadge copy={statusCopy} />
                                <span className="text-xs text-muted-foreground">{statusCopy.testCopy}</span>
                                {current.route_is_default ? (
                                    <span className="border border-border bg-muted px-1.5 py-0.5 text-[11px]">
                                        Default
                                    </span>
                                ) : null}
                            </div>

                            {current.last_test_error ? (
                                <div
                                    role="alert"
                                    className="border border-border bg-warning-tint px-3 py-2 text-on-warning-tint"
                                >
                                    Last test error: {current.last_test_error}
                                </div>
                            ) : null}
                            {actionError ? <ProblemAlert error={actionError} /> : null}
                            <div role="status" aria-live="polite" aria-atomic="true" className="min-h-5 text-sm">
                                {message}
                            </div>

                            <dl className="grid grid-cols-1 gap-x-6 gap-y-2 sm:grid-cols-2">
                                <div>
                                    <dt className="text-muted-foreground">Provider</dt>
                                    <dd className="font-medium">
                                        {manifest?.name ?? current.provider_key}{' '}
                                        <code className="font-mono text-xs text-muted-foreground">
                                            {current.provider_key}
                                        </code>
                                    </dd>
                                </div>
                                <div>
                                    <dt className="text-muted-foreground">Credential source</dt>
                                    <dd>
                                        {envManaged ? 'Deployment environment' : current.credential_source || 'Stored'}
                                    </dd>
                                </div>
                                <div>
                                    <dt className="text-muted-foreground">Last test</dt>
                                    <dd>
                                        {current.last_test_status ?? 'Not tested'} <Ts value={current.last_tested_at} />
                                        {current.last_test_latency_ms != null
                                            ? ` (${current.last_test_latency_ms} ms)`
                                            : ''}
                                    </dd>
                                </div>
                                <div>
                                    <dt className="text-muted-foreground">Health</dt>
                                    <dd>
                                        {current.health_status || 'unknown'}
                                        {current.health_detail ? ` · ${current.health_detail}` : ''}
                                    </dd>
                                </div>
                                <div>
                                    <dt className="text-muted-foreground">Routing</dt>
                                    <dd>
                                        priority {detail?.routing.priority ?? current.route_priority} ·{' '}
                                        {(detail?.routing.enabled ?? current.route_enabled) ? 'enabled' : 'disabled'} ·{' '}
                                        {(detail?.routing.is_default ?? current.route_is_default)
                                            ? 'default'
                                            : 'not default'}
                                    </dd>
                                </div>
                                <div>
                                    <dt className="text-muted-foreground">Scopes / auth</dt>
                                    <dd>{current.auth_type || '—'}</dd>
                                </div>
                                {detail?.callback_url ? (
                                    <div className="sm:col-span-2">
                                        <dt className="text-muted-foreground">Callback URL</dt>
                                        <dd className="flex flex-wrap items-center gap-2 break-all">
                                            <code className="font-mono text-xs">{detail.callback_url}</code>
                                            <CopyButton value={detail.callback_url} label="Copy callback URL" />
                                        </dd>
                                    </div>
                                ) : null}
                            </dl>

                            {fallbackPublic.length > 0 ? (
                                <div>
                                    <h3 className="mb-1 font-medium">Public configuration</h3>
                                    <dl className="grid grid-cols-1 gap-x-6 gap-y-1 text-xs sm:grid-cols-2">
                                        {fallbackPublic.map((entry) => (
                                            <div key={entry.key}>
                                                <dt className="text-muted-foreground">{entry.label}</dt>
                                                <dd className="break-words font-mono">{entry.value}</dd>
                                            </div>
                                        ))}
                                    </dl>
                                </div>
                            ) : null}

                            {capabilities.length > 0 ? (
                                <div>
                                    <h3 className="mb-1 font-medium">Capabilities</h3>
                                    <ul className="flex flex-wrap gap-1.5">
                                        {capabilities.map((capability) => (
                                            <li
                                                key={capability}
                                                className="border border-border bg-muted/40 px-2 py-0.5 text-xs text-muted-foreground"
                                            >
                                                {capability}
                                            </li>
                                        ))}
                                    </ul>
                                </div>
                            ) : null}

                            <div className="flex flex-wrap gap-2">
                                {canManage ? (
                                    <Button
                                        type="button"
                                        size="sm"
                                        variant="outline"
                                        aria-busy={busy === 'test'}
                                        disabled={busy !== null || current.status === 'disabled'}
                                        title={
                                            current.status === 'disabled'
                                                ? 'Enable the connection before testing'
                                                : undefined
                                        }
                                        onClick={() => void testConnection()}
                                    >
                                        {busy === 'test' ? 'Testing…' : 'Test connection'}
                                    </Button>
                                ) : null}
                                {canManage && !readOnly ? (
                                    <Button
                                        type="button"
                                        size="sm"
                                        variant="outline"
                                        disabled={busy !== null || editing}
                                        onClick={startEdit}
                                    >
                                        Edit
                                    </Button>
                                ) : null}
                                {canManage && !readOnly ? (
                                    <Button
                                        type="button"
                                        size="sm"
                                        variant="outline"
                                        disabled={busy !== null}
                                        onClick={() => void toggleEnabled()}
                                    >
                                        {busy === 'disable'
                                            ? 'Disabling…'
                                            : busy === 'enable'
                                              ? 'Enabling…'
                                              : current.status === 'disabled'
                                                ? 'Enable'
                                                : 'Disable'}
                                    </Button>
                                ) : null}
                                {canManage && !readOnly ? (
                                    <Button
                                        type="button"
                                        size="sm"
                                        variant="outline"
                                        disabled={busy !== null}
                                        onClick={() => {
                                            setDeleteError(null);
                                            setDeleteOpen(true);
                                        }}
                                    >
                                        Disconnect
                                    </Button>
                                ) : null}
                            </div>
                            {!canManage ? (
                                <p className="text-xs text-muted-foreground">
                                    Connection tests and changes require administrator access.
                                </p>
                            ) : null}

                            {editing && canManage && !readOnly ? (
                                <form
                                    className="space-y-3 border border-border bg-muted/30 p-3"
                                    onSubmit={(event) => {
                                        event.preventDefault();
                                        void saveEdit();
                                    }}
                                >
                                    <h3 className="font-medium">Edit connection</h3>
                                    <p className="text-xs text-muted-foreground">
                                        Secret fields are never returned. Leave secret fields blank to keep the current
                                        values; entering a new value rotates the credential and requires a new test.
                                    </p>
                                    <Field label="Connection name" htmlFor="conn-edit-name">
                                        <Input
                                            id="conn-edit-name"
                                            value={editName}
                                            onChange={(event) => setEditName(event.target.value)}
                                        />
                                    </Field>
                                    {publicFields.map((field) => (
                                        <Field
                                            key={field.key}
                                            label={`${field.label}${field.required ? ' *' : ''}`}
                                            htmlFor={`conn-edit-public-${field.key}`}
                                            hint={field.help ?? undefined}
                                        >
                                            {field.kind === 'select' && (field.options?.length ?? 0) > 0 ? (
                                                <select
                                                    id={`conn-edit-public-${field.key}`}
                                                    className="h-9 w-full rounded-md border border-input bg-background px-3 text-sm"
                                                    value={editPublic[field.key] ?? ''}
                                                    onChange={(event) =>
                                                        setEditPublic((prev) => ({
                                                            ...prev,
                                                            [field.key]: event.target.value,
                                                        }))
                                                    }
                                                >
                                                    {(field.options ?? []).map((option) => {
                                                        const value =
                                                            typeof option === 'string' ? option : option.value;
                                                        const label =
                                                            typeof option === 'string' ? option : option.label;
                                                        return (
                                                            <option key={value} value={value}>
                                                                {label}
                                                            </option>
                                                        );
                                                    })}
                                                </select>
                                            ) : field.kind === 'textarea' ? (
                                                <Textarea
                                                    id={`conn-edit-public-${field.key}`}
                                                    value={editPublic[field.key] ?? ''}
                                                    placeholder={field.placeholder ?? undefined}
                                                    onChange={(event) =>
                                                        setEditPublic((prev) => ({
                                                            ...prev,
                                                            [field.key]: event.target.value,
                                                        }))
                                                    }
                                                />
                                            ) : (
                                                <Input
                                                    id={`conn-edit-public-${field.key}`}
                                                    type={field.kind === 'number' ? 'number' : 'text'}
                                                    value={editPublic[field.key] ?? ''}
                                                    placeholder={field.placeholder ?? undefined}
                                                    onChange={(event) =>
                                                        setEditPublic((prev) => ({
                                                            ...prev,
                                                            [field.key]: event.target.value,
                                                        }))
                                                    }
                                                />
                                            )}
                                        </Field>
                                    ))}
                                    {secretFields.map((field) => (
                                        <Field
                                            key={field.key}
                                            label={`${field.label}${field.required ? ' *' : ''}`}
                                            htmlFor={`conn-edit-secret-${field.key}`}
                                            hint={field.help ?? 'Leave blank to keep the current value.'}
                                        >
                                            <Input
                                                id={`conn-edit-secret-${field.key}`}
                                                type="password"
                                                autoComplete="new-password"
                                                value={editCredentials[field.key] ?? ''}
                                                placeholder="Leave blank to keep current"
                                                onChange={(event) =>
                                                    setEditCredentials((prev) => ({
                                                        ...prev,
                                                        [field.key]: event.target.value,
                                                    }))
                                                }
                                            />
                                        </Field>
                                    ))}
                                    {saveError ? <ProblemAlert error={saveError} /> : null}
                                    <div className="flex flex-wrap gap-2">
                                        <Button type="submit" size="sm" disabled={busy !== null}>
                                            {busy === 'save' ? 'Saving…' : 'Save changes'}
                                        </Button>
                                        <Button
                                            type="button"
                                            size="sm"
                                            variant="outline"
                                            disabled={busy !== null}
                                            onClick={() => setEditing(false)}
                                        >
                                            Cancel
                                        </Button>
                                    </div>
                                </form>
                            ) : null}
                        </div>
                    ) : null}

                    <DialogFooter>
                        <Button type="button" variant="outline" onClick={onClose}>
                            Close
                        </Button>
                    </DialogFooter>
                </DialogContent>
            </Dialog>

            <ConfirmDialog
                open={deleteOpen}
                onOpenChange={(next) => {
                    if (!next) setDeleteOpen(false);
                }}
                title="Disconnect connection?"
                description={
                    current ? (
                        <>
                            <strong>{current.name}</strong> will be removed from routing and cannot be restored.
                            {current.route_is_default
                                ? ' It is currently the default for this channel; choose a new default after disconnecting.'
                                : ''}
                        </>
                    ) : null
                }
                confirmLabel="Disconnect"
                confirmVariant="destructive"
                busy={busy === 'delete'}
                error={deleteError}
                onConfirm={() => void confirmDelete()}
            />
        </>
    );
}
