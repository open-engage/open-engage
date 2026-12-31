import * as React from 'react';

import { apiPost, type ApiErrorInfo } from '../../lib/api';
import { channelMeta } from '../../lib/channels';
import { toast } from '../../lib/toast';
import type { ChannelProviderManifest, CustomProvider, CustomProviderValidateResult } from '../../lib/types';
import { Field, ProblemAlert, fieldMessage, parseJsonText } from '../forms';
import { Button } from '../ui/button';
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '../ui/dialog';
import { Input } from '../ui/input';
import { Textarea } from '../ui/textarea';

export interface CustomProviderDraft {
    provider_key: string;
    channel: string;
    name: string;
    description?: string;
    accent?: string;
    initials?: string;
    auth_type: string;
    config_schema: unknown[];
    request_template: Record<string, unknown>;
    response_mapping: Record<string, unknown>;
    callback_enabled: boolean;
    capabilities: Record<string, unknown>;
}

export type CustomProviderDraftResult = { ok: true; payload: CustomProviderDraft } | { ok: false; error: string };

function parseJsonField(
    label: string,
    text: string,
    expected: 'array' | 'object',
): { ok: true; value: unknown } | { ok: false; error: string } {
    if (text.trim() === '') {
        return { ok: true, value: expected === 'array' ? [] : {} };
    }
    const parsed = parseJsonText(text);
    if (!parsed.ok) {
        return { ok: false, error: `${label}: ${parsed.error}` };
    }
    if (expected === 'array' && !Array.isArray(parsed.value)) {
        return { ok: false, error: `${label} must be a JSON array.` };
    }
    if (
        expected === 'object' &&
        (parsed.value === null || typeof parsed.value !== 'object' || Array.isArray(parsed.value))
    ) {
        return { ok: false, error: `${label} must be a JSON object.` };
    }
    return { ok: true, value: parsed.value };
}

/** Pure draft → API payload builder with local JSON validation. */
export function buildCustomProviderDraft(draft: {
    providerKey: string;
    channel: string;
    name: string;
    description: string;
    accent: string;
    initials: string;
    authType: string;
    configSchema: string;
    requestTemplate: string;
    responseMapping: string;
    capabilities: string;
    callbackEnabled: boolean;
}): CustomProviderDraftResult {
    const configSchema = parseJsonField('Config schema', draft.configSchema, 'array');
    if (!configSchema.ok) return configSchema;
    const requestTemplate = parseJsonField('Request template', draft.requestTemplate, 'object');
    if (!requestTemplate.ok) return requestTemplate;
    const responseMapping = parseJsonField('Response mapping', draft.responseMapping, 'object');
    if (!responseMapping.ok) return responseMapping;
    const capabilities = parseJsonField('Capabilities', draft.capabilities, 'object');
    if (!capabilities.ok) return capabilities;
    const payload: CustomProviderDraft = {
        provider_key: draft.providerKey.trim(),
        channel: draft.channel,
        name: draft.name.trim(),
        auth_type: draft.authType.trim(),
        config_schema: configSchema.value as unknown[],
        request_template: requestTemplate.value as Record<string, unknown>,
        response_mapping: responseMapping.value as Record<string, unknown>,
        callback_enabled: draft.callbackEnabled,
        capabilities: capabilities.value as Record<string, unknown>,
    };
    if (draft.description.trim()) payload.description = draft.description.trim();
    if (draft.accent.trim()) payload.accent = draft.accent.trim();
    if (draft.initials.trim()) payload.initials = draft.initials.trim();
    return { ok: true, payload };
}

export function CustomProviderDialog({
    open,
    onOpenChange,
    channel,
    csrf,
    onCreated,
}: {
    open: boolean;
    onOpenChange: (open: boolean) => void;
    channel: string;
    csrf: string | null;
    onCreated: (providerKey: string, manifest: ChannelProviderManifest | null) => void;
}) {
    const [providerKey, setProviderKey] = React.useState('');
    const [name, setName] = React.useState('');
    const [description, setDescription] = React.useState('');
    const [accent, setAccent] = React.useState('#64748B');
    const [initials, setInitials] = React.useState('');
    const [authType, setAuthType] = React.useState('api_key');
    const [configSchema, setConfigSchema] = React.useState('[]');
    const [requestTemplate, setRequestTemplate] = React.useState('{}');
    const [responseMapping, setResponseMapping] = React.useState('{}');
    const [capabilities, setCapabilities] = React.useState('{}');
    const [callbackEnabled, setCallbackEnabled] = React.useState(false);
    const [busy, setBusy] = React.useState<'validate' | 'save' | null>(null);
    const [error, setError] = React.useState<ApiErrorInfo | null>(null);
    const [localError, setLocalError] = React.useState<string | null>(null);
    const [validated, setValidated] = React.useState<ChannelProviderManifest | null>(null);

    React.useEffect(() => {
        if (!open) return;
        setError(null);
        setLocalError(null);
        setValidated(null);
        setBusy(null);
    }, [open]);

    const draft = () => ({
        providerKey,
        channel,
        name,
        description,
        accent,
        initials,
        authType,
        configSchema,
        requestTemplate,
        responseMapping,
        capabilities,
        callbackEnabled,
    });

    const validate = async (): Promise<CustomProviderDraft | null> => {
        setError(null);
        setLocalError(null);
        setValidated(null);
        const built = buildCustomProviderDraft(draft());
        if (!built.ok) {
            setLocalError(built.error);
            return null;
        }
        setBusy('validate');
        const res = await apiPost<CustomProviderValidateResult>(
            '/v1/channels/custom-providers/validate',
            built.payload,
            { csrf, quiet: true },
        );
        setBusy(null);
        if (!res.ok || !res.data?.valid) {
            setError(res.error);
            if (!res.error) setLocalError('The custom provider definition is not valid.');
            return null;
        }
        setValidated(res.data.manifest);
        return built.payload;
    };

    const save = async () => {
        setError(null);
        setLocalError(null);
        const built = buildCustomProviderDraft(draft());
        if (!built.ok) {
            setLocalError(built.error);
            return;
        }
        setBusy('save');
        const res = await apiPost<{ provider: CustomProvider }>('/v1/channels/custom-providers', built.payload, {
            csrf,
            quiet: true,
        });
        setBusy(null);
        if (!res.ok || !res.data?.provider) {
            setError(res.error);
            if (!res.error) setLocalError('The custom provider could not be saved.');
            return;
        }
        toast.success('Custom provider created.');
        onCreated(res.data.provider.provider_key, validated);
        onOpenChange(false);
    };

    const meta = channelMeta(channel);

    return (
        <Dialog open={open} onOpenChange={onOpenChange}>
            <DialogContent className="max-h-[90vh] overflow-y-auto sm:max-w-2xl">
                <DialogHeader>
                    <DialogTitle>Add custom provider — {meta.label}</DialogTitle>
                    <DialogDescription>
                        Define a declarative HTTP provider for {meta.label}. Open-Engage stores the definition and sends
                        configured HTTP requests; it never executes code or plugins.
                    </DialogDescription>
                </DialogHeader>
                <form
                    className="space-y-3"
                    onSubmit={(event) => {
                        event.preventDefault();
                        void validate();
                    }}
                >
                    <div className="grid gap-3 sm:grid-cols-2">
                        <Field
                            label="Provider key"
                            htmlFor="custom-provider-key"
                            error={fieldMessage(error, 'provider_key')}
                            hint="Lowercase identifier used in API calls."
                        >
                            <Input
                                id="custom-provider-key"
                                value={providerKey}
                                onChange={(event) => setProviderKey(event.target.value)}
                                placeholder="my_provider"
                                autoComplete="off"
                                required
                            />
                        </Field>
                        <Field label="Channel">
                            <Input value={`${meta.label} (${channel})`} readOnly aria-readonly="true" />
                        </Field>
                        <Field label="Name" htmlFor="custom-provider-name" error={fieldMessage(error, 'name')}>
                            <Input
                                id="custom-provider-name"
                                value={name}
                                onChange={(event) => setName(event.target.value)}
                                placeholder="My Provider"
                                required
                            />
                        </Field>
                        <Field
                            label="Auth type"
                            htmlFor="custom-provider-auth"
                            error={fieldMessage(error, 'auth_type')}
                        >
                            <Input
                                id="custom-provider-auth"
                                value={authType}
                                onChange={(event) => setAuthType(event.target.value)}
                                placeholder="api_key"
                                required
                            />
                        </Field>
                        <Field
                            label="Initials"
                            htmlFor="custom-provider-initials"
                            error={fieldMessage(error, 'initials')}
                        >
                            <Input
                                id="custom-provider-initials"
                                value={initials}
                                onChange={(event) => setInitials(event.target.value)}
                                placeholder="MP"
                                maxLength={4}
                            />
                        </Field>
                        <Field label="Accent" htmlFor="custom-provider-accent" error={fieldMessage(error, 'accent')}>
                            <Input
                                id="custom-provider-accent"
                                value={accent}
                                onChange={(event) => setAccent(event.target.value)}
                                placeholder="#64748B"
                            />
                        </Field>
                    </div>
                    <Field label="Description" htmlFor="custom-provider-description">
                        <Textarea
                            id="custom-provider-description"
                            value={description}
                            onChange={(event) => setDescription(event.target.value)}
                            rows={2}
                            placeholder="What this provider sends"
                        />
                    </Field>

                    <details className="border border-border p-3">
                        <summary className="cursor-pointer text-sm font-medium focus-visible:ring-2 focus-visible:ring-ring">
                            Advanced request and mapping JSON
                        </summary>
                        <div className="mt-3 space-y-3">
                            <Field
                                label="Config schema (JSON array)"
                                htmlFor="custom-provider-schema"
                                error={fieldMessage(error, 'config_schema')}
                            >
                                <Textarea
                                    id="custom-provider-schema"
                                    value={configSchema}
                                    onChange={(event) => setConfigSchema(event.target.value)}
                                    rows={4}
                                    spellCheck={false}
                                    className="font-mono text-xs"
                                />
                            </Field>
                            <Field
                                label="Request template (JSON object)"
                                htmlFor="custom-provider-request"
                                error={fieldMessage(error, 'request_template')}
                            >
                                <Textarea
                                    id="custom-provider-request"
                                    value={requestTemplate}
                                    onChange={(event) => setRequestTemplate(event.target.value)}
                                    rows={4}
                                    spellCheck={false}
                                    className="font-mono text-xs"
                                />
                            </Field>
                            <Field
                                label="Response mapping (JSON object)"
                                htmlFor="custom-provider-response"
                                error={fieldMessage(error, 'response_mapping')}
                            >
                                <Textarea
                                    id="custom-provider-response"
                                    value={responseMapping}
                                    onChange={(event) => setResponseMapping(event.target.value)}
                                    rows={4}
                                    spellCheck={false}
                                    className="font-mono text-xs"
                                />
                            </Field>
                            <Field label="Capabilities (JSON object)" htmlFor="custom-provider-capabilities">
                                <Textarea
                                    id="custom-provider-capabilities"
                                    value={capabilities}
                                    onChange={(event) => setCapabilities(event.target.value)}
                                    rows={3}
                                    spellCheck={false}
                                    className="font-mono text-xs"
                                />
                            </Field>
                            <label className="flex items-center gap-2 text-sm">
                                <input
                                    type="checkbox"
                                    checked={callbackEnabled}
                                    onChange={(event) => setCallbackEnabled(event.target.checked)}
                                />
                                Enable inbound callback URL
                            </label>
                        </div>
                    </details>

                    {localError ? (
                        <div
                            role="alert"
                            className="border border-border bg-warning-tint px-3 py-2 text-sm text-on-warning-tint"
                        >
                            {localError}
                        </div>
                    ) : null}
                    {error ? <ProblemAlert error={error} /> : null}
                    {validated ? (
                        <div
                            role="status"
                            className="border border-border bg-success-tint px-3 py-2 text-sm text-on-success-tint"
                        >
                            Definition valid: {validated.name} ({validated.provider_key})
                        </div>
                    ) : null}

                    <DialogFooter>
                        <Button type="button" variant="outline" onClick={() => onOpenChange(false)}>
                            Cancel
                        </Button>
                        <Button type="submit" variant="outline" disabled={busy !== null}>
                            {busy === 'validate' ? 'Validating…' : 'Validate'}
                        </Button>
                        <Button type="button" disabled={busy !== null} onClick={() => void save()}>
                            {busy === 'save' ? 'Saving…' : 'Save provider'}
                        </Button>
                    </DialogFooter>
                </form>
            </DialogContent>
        </Dialog>
    );
}
