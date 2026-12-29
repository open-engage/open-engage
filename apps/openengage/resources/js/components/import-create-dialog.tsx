import * as React from 'react';

import { toast } from '../lib/toast';

import { apiGet, apiPost, apiUpload } from '../lib/api';
import type { ApiErrorInfo } from '../lib/api';
import { IMPORT_MAPPING_TEMPLATE } from '../lib/templates';
import type { ImportJob } from '../lib/types';
import { Badge } from './ui/badge';
import { Button } from './ui/button';
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from './ui/dialog';
import { Input } from './ui/input';
import { Textarea } from './ui/textarea';
import { Checkbox } from './ui/checkbox';
import { Field as FieldRoot, FieldLabel } from './ui/field';
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from './ui/select';
import { Field, ProblemAlert, fieldMessage } from './forms';
import { dryRunBlocker, IMPORT_STEP_LABELS as STEPS } from './imports/steps';
import { ImportStepper, wizardStepReachable } from './import-steps';
import { DryRunDiffCards } from './imports/DryRunDiffCards';
import { ImportErrorsTable } from './imports/ImportErrorsTable';
import { consentSummary, identitySummary } from './imports/reconciliation';
import type { ImportErrorRow } from '../lib/types';
import { cn } from '../lib/utils';

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const SAMPLE_BYTES = 65_536;

interface PresetIdentifier {
    type: string;
    from: unknown;
    required?: boolean;
    transforms?: unknown;
    target: string;
}

interface PresetAttribute {
    name: string;
    from: unknown;
    type?: string | null;
    pii?: boolean;
    target: string;
}

interface ImportPreset {
    key: string;
    name: string;
    provider: string;
    provider_label: string;
    entity: string;
    source_format: string;
    yaml: string;
    identifiers: PresetIdentifier[];
    attributes: PresetAttribute[];
    required_ids: PresetIdentifier[];
    events?: Record<string, unknown> | null;
}

interface PreviewSample {
    row_number?: number;
    redacted_source?: string;
    identifiers?: Array<{ type?: string; value?: string; target?: string }>;
    attributes?: Record<string, unknown>;
    events?: Array<{ type?: string; occurred_at?: string }>;
    events_filtered?: number;
    error?: { field?: string; code?: string; message?: string };
}

interface MappingPreview {
    source_format?: string;
    provider?: string;
    mapping_yaml?: string;
    mapping_json?: Record<string, unknown>;
    selectors?: Array<{
        source?: unknown;
        target?: string;
        kind?: string;
        required?: boolean;
        pii?: boolean;
        transforms?: unknown;
    }>;
    headers?: string[];
    unmapped_columns?: string[];
    unmapped_count?: number;
    sample_rows?: PreviewSample[];
    rows_sampled?: number;
    rows_mapped?: number;
    rows_skipped?: number;
    errors?: Array<{ row_number?: number; field?: string; code?: string; message?: string }>;
    required_identifiers?: Array<{
        type: string;
        required: boolean;
        present_in_sample: boolean;
        source?: unknown;
        target?: string;
    }>;
    required_ids_ok?: boolean;
    sample_bounded?: boolean;
}

// Only use the server's redacted projection. The raw CSV fragment may be
// truncated or contain quoted delimiters, and is not a JSON object.
function sampleForTarget(preview: MappingPreview, target: string, pii?: boolean): string {
    if (target === 'skip') return '—';
    if (pii || target.startsWith('profile.')) return '[REDACTED]';
    for (const sample of preview.sample_rows ?? []) {
        const value =
            target === 'event.name'
                ? sample.events?.[0]?.type
                : target === 'event.occurred_at'
                  ? sample.events?.[0]?.occurred_at
                  : target.startsWith('attributes.')
                    ? sample.attributes?.[target.slice('attributes.'.length)]
                    : undefined;
        if (typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean') return String(value);
    }
    return '—';
}

export function ImportCreateDialog({
    open,
    onOpenChange,
    csrf,
    fixedDryRunId,
    initialMapping,
    initialFileNames,
    initialBackfill,
    initialSuppressTriggers,
    onCreated,
    inline = false,
}: {
    open: boolean;
    onOpenChange: (open: boolean) => void;
    csrf: string | null;
    inline?: boolean;
    /** When set, the dialog creates a real run tied to this completed dry run. */
    fixedDryRunId?: string | null;
    /** Persisted mapping for the linked dry run (re-selection on real run). */
    initialMapping?: string | null;
    /** File names recorded on the linked dry run (for re-selection guidance). */
    initialFileNames?: string[];
    /** Policy options recorded on the linked dry run; reused for the real run. */
    initialBackfill?: boolean | null;
    initialSuppressTriggers?: boolean | null;
    onCreated: (job: ImportJob) => void;
}) {
    const [step, setStep] = React.useState(0);
    const [files, setFiles] = React.useState<File[]>([]);
    const [mappingText, setMappingText] = React.useState(IMPORT_MAPPING_TEMPLATE);
    const [mappingMode, setMappingMode] = React.useState<'yaml' | 'json'>('yaml');
    const [presets, setPresets] = React.useState<ImportPreset[]>([]);
    const [presetError, setPresetError] = React.useState<string | null>(null);
    const [presetKey, setPresetKey] = React.useState<string | null>(null);
    const [sourceFormat, setSourceFormat] = React.useState('CSV');
    const [preview, setPreview] = React.useState<MappingPreview | null>(null);
    const [previewBusy, setPreviewBusy] = React.useState(false);
    const [previewError, setPreviewError] = React.useState<ApiErrorInfo | null>(null);
    const [dryRun, setDryRun] = React.useState(true);
    const [dryRunId, setDryRunId] = React.useState('');
    const [allowErrors, setAllowErrors] = React.useState(false);
    const [backfill, setBackfill] = React.useState(true);
    const [suppressTriggers, setSuppressTriggers] = React.useState(true);
    const [maxRows, setMaxRows] = React.useState('');
    const [sampleRows, setSampleRows] = React.useState('');
    const [idemKey, setIdemKey] = React.useState('');
    const [error, setError] = React.useState<ApiErrorInfo | null>(null);
    const [busy, setBusy] = React.useState(false);
    const [createdDryRun, setCreatedDryRun] = React.useState<ImportJob | null>(null);
    const [dryRunErrors, setDryRunErrors] = React.useState<ImportErrorRow[]>([]);
    const [dryRunErrorsNext, setDryRunErrorsNext] = React.useState<string | null>(null);
    const [dryRunErrorsCursor, setDryRunErrorsCursor] = React.useState<string | null>(null);
    const [fileHashes, setFileHashes] = React.useState<Record<string, string>>({});

    React.useEffect(() => {
        if (open) {
            setStep(0);
            setFiles([]);
            setMappingText(fixedDryRunId ? (initialMapping ?? IMPORT_MAPPING_TEMPLATE) : IMPORT_MAPPING_TEMPLATE);
            setMappingMode('yaml');
            setPresetKey(null);
            setSourceFormat('CSV');
            setPreview(null);
            setPreviewError(null);
            setDryRun(fixedDryRunId ? false : true);
            setDryRunId(fixedDryRunId ?? '');
            setAllowErrors(false);
            setBackfill(fixedDryRunId ? (initialBackfill ?? true) : true);
            setSuppressTriggers(fixedDryRunId ? (initialSuppressTriggers ?? true) : true);
            setMaxRows('');
            setSampleRows('');
            setIdemKey('');
            setError(null);
            setCreatedDryRun(null);
            setDryRunErrors([]);
            setDryRunErrorsNext(null);
            setDryRunErrorsCursor(null);
            setFileHashes({});
        }
    }, [open, fixedDryRunId, initialMapping, initialBackfill, initialSuppressTriggers]);

    React.useEffect(() => {
        if (!open || presets.length > 0) {
            return;
        }
        let cancelled = false;
        void apiGet<{ presets: ImportPreset[] }>('/v1/imports/presets', { quiet: true }).then((result) => {
            if (cancelled) return;
            if (result.ok && result.data) {
                setPresets(Array.isArray(result.data.presets) ? result.data.presets : []);
                setPresetError(null);
            } else {
                setPresetError('Preset catalog unavailable; you can paste a mapping manually.');
            }
        });
        return () => {
            cancelled = true;
        };
    }, [open, presets.length]);

    // Bounded preview: only the first 64 KiB of the first selected file is read.
    React.useEffect(() => {
        if (!open || step < 1 || !mappingText.trim()) {
            setPreviewBusy(false);
            return;
        }
        setPreview(null);
        setPreviewError(null);
        const controller = new AbortController();
        const timer = window.setTimeout(async () => {
            setPreviewBusy(true);
            let sample = '';
            try {
                const first = files[0];
                if (first && /\.gz(ip)?$/i.test(first.name)) {
                    const DecompressionCtor = (
                        window as unknown as { DecompressionStream?: typeof DecompressionStream }
                    ).DecompressionStream;
                    if (DecompressionCtor) {
                        const stream = first.stream().pipeThrough(new DecompressionCtor('gzip'));
                        const buf = await new Response(stream).arrayBuffer();
                        sample = new TextDecoder().decode(buf.slice(0, SAMPLE_BYTES));
                    }
                } else if (first) {
                    sample = await first.slice(0, SAMPLE_BYTES).text();
                }
            } catch {
                sample = '';
            }
            const result = await apiPost<MappingPreview>(
                '/v1/imports/preview',
                { mapping: mappingText, sample },
                { csrf, quiet: true, signal: controller.signal },
            );
            if (controller.signal.aborted) {
                return;
            }
            setPreviewBusy(false);
            if (result.ok && result.data) {
                setPreview(result.data);
                setPreviewError(null);
            } else {
                setPreview(null);
                setPreviewError(result.error ?? { detail: 'Mapping preview failed.' });
            }
        }, 350);
        return () => {
            window.clearTimeout(timer);
            controller.abort();
        };
    }, [open, step, mappingText, files, csrf]);

    const createdDryRunId = createdDryRun?.import_id ?? null;
    const createdDryRunState = createdDryRun?.state ?? null;
    const blocked = createdDryRun ? dryRunBlocker(createdDryRun, Number(sampleRows), allowErrors) : null;
    React.useEffect(() => {
        if (
            !open ||
            !createdDryRunId ||
            !createdDryRunState ||
            ['completed', 'failed', 'cancelled'].includes(createdDryRunState)
        )
            return;
        const controller = new AbortController();
        let timer: number;
        const poll = async () => {
            const result = await apiGet<ImportJob>(`/v1/imports/${createdDryRunId}`, {
                quiet: true,
                signal: controller.signal,
            });
            if (controller.signal.aborted) return;
            if (result.ok && result.data) {
                const job = result.data;
                setCreatedDryRun((current) => (current?.import_id === createdDryRunId ? job : current));
                if (['completed', 'failed', 'cancelled'].includes(job.state)) return;
            }
            timer = window.setTimeout(poll, 1500);
        };
        timer = window.setTimeout(poll, 1500);
        return () => {
            window.clearTimeout(timer);
            controller.abort();
        };
    }, [open, createdDryRunId, createdDryRunState]);

    React.useEffect(() => {
        if (!open || !createdDryRunId || createdDryRunState === null) {
            return;
        }
        if (!['completed', 'failed'].includes(createdDryRunState)) {
            return;
        }
        let cancelled = false;
        const cursorParam = dryRunErrorsCursor ? `&cursor=${encodeURIComponent(dryRunErrorsCursor)}` : '';
        void apiGet<{ data: ImportErrorRow[]; next_cursor: string | null }>(
            `/v1/imports/${createdDryRunId}/errors?limit=25${cursorParam}`,
            { quiet: true },
        ).then((result) => {
            if (cancelled) return;
            if (result.ok && result.data) {
                setDryRunErrors(result.data.data ?? []);
                setDryRunErrorsNext(result.data.next_cursor ?? null);
            }
        });
        return () => {
            cancelled = true;
        };
    }, [open, createdDryRunId, createdDryRunState, dryRunErrorsCursor]);

    const groupedPresets = React.useMemo(() => {
        const groups = new Map<string, ImportPreset[]>();
        for (const preset of presets) {
            const list = groups.get(preset.provider_label) ?? [];
            list.push(preset);
            groups.set(preset.provider_label, list);
        }
        return [...groups.entries()];
    }, [presets]);

    const applyPreset = (preset: ImportPreset) => {
        setPresetKey(preset.key);
        setMappingText(preset.yaml);
        setMappingMode('yaml');
        setPreview(null);
        setError(null);
        setCreatedDryRun(null);
    };

    const switchMappingMode = (mode: 'yaml' | 'json') => {
        if (mode === mappingMode) return;
        if (!preview?.mapping_json || !preview?.mapping_yaml) {
            setError({ detail: 'Wait for a valid mapping preview before switching format.', code: 'invalid_payload' });
            return;
        }
        setMappingText(mode === 'json' ? JSON.stringify(preview.mapping_json, null, 2) : preview.mapping_yaml);
        setMappingMode(mode);
        setError(null);
        setCreatedDryRun(null);
    };

    const selectFiles = (selected: File[]) => {
        setCreatedDryRun(null);
        setFiles(selected);
        void Promise.all(
            selected.map(async (file) => {
                try {
                    const digest = await crypto.subtle.digest('SHA-256', await file.arrayBuffer());
                    return [
                        file.name,
                        Array.from(new Uint8Array(digest))
                            .map((byte) => byte.toString(16).padStart(2, '0'))
                            .join(''),
                    ] as const;
                } catch {
                    return null;
                }
            }),
        ).then((entries) => {
            const hashes: Record<string, string> = {};
            for (const entry of entries) {
                if (entry) hashes[entry[0]] = entry[1];
            }
            setFileHashes(hashes);
        });
        setPreview(null);
        setError(null);
        const archive = selected.find((file) => /\.zip$/i.test(file.name));
        if (archive) {
            setError({
                detail: 'ZIP archives are not supported. Upload CSV, NDJSON, or gzip-compressed CSV/NDJSON.',
                code: 'unsupported_media_type',
            });
        }
    };

    const validateStep = (index: number): ApiErrorInfo | null => {
        if (index === 0 && files.length === 0 && !fixedDryRunId) {
            return { detail: 'At least one CSV or NDJSON file is required.', code: 'invalid_payload' };
        }
        if (index === 0 && files.some((file) => /\.zip$/i.test(file.name))) {
            return {
                detail: 'ZIP archives are not supported. Upload CSV, NDJSON, or gzip-compressed CSV/NDJSON.',
                code: 'unsupported_media_type',
            };
        }
        if (index === 1 && !mappingText.trim()) {
            return { detail: 'Mapping is required (YAML or JSON).', code: 'invalid_payload' };
        }
        if (index === 1) {
            if (!dryRun && !UUID_RE.test(dryRunId.trim())) {
                return {
                    detail: 'A real run requires a completed dry_run_id (uuid).',
                    code: 'invalid_payload',
                };
            }
            if (maxRows.trim()) {
                const n = Number(maxRows);
                if (!Number.isInteger(n) || n < 1) {
                    return { detail: 'max_rows must be a positive integer.', code: 'invalid_payload' };
                }
            }
            if (sampleRows.trim()) {
                const n = Number(sampleRows);
                if (!Number.isInteger(n) || n < 0 || n > 10000) {
                    return { detail: 'sample_rows must be an integer from 0 to 10000.', code: 'invalid_payload' };
                }
            }
        }
        return null;
    };

    const runDryRunCreation = async (): Promise<boolean> => {
        const options: Record<string, unknown> = {
            dry_run: true,
            allow_errors: allowErrors,
            backfill,
            suppress_triggers: suppressTriggers,
            sample_rows: sampleRows.trim() ? Number(sampleRows) : 0,
        };
        if (maxRows.trim()) {
            options.max_rows = Number(maxRows);
        }
        const form = new FormData();
        form.append('mapping', new Blob([mappingText], { type: 'application/yaml' }), 'mapping.yaml');
        form.append('options', new Blob([JSON.stringify(options)], { type: 'application/json' }), 'options.json');
        files.forEach((file, index) => {
            form.append('file', file, file.name);
            const declared = fileHashes[file.name];
            if (declared) {
                form.append(`file_sha256_${index}`, declared);
            }
        });
        const headers: Record<string, string> = {};
        if (idemKey.trim()) {
            headers['Idempotency-Key'] = `dry-run:${idemKey.trim()}`;
        }
        setBusy(true);
        setError(null);
        const result = await apiUpload<ImportJob>('/v1/imports', form, { csrf, quiet: true, headers });
        setBusy(false);
        if (result.ok && result.data) {
            setCreatedDryRun(result.data);
            setDryRunErrorsCursor(null);
            setDryRunErrors([]);
            toast.success('Dry run created — review the diff, then run the migration.');
            return true;
        }
        setError(result.error);
        return false;
    };

    const next = async () => {
        const problem = validateStep(step);
        if (problem) {
            setError(problem);
            return;
        }
        setError(null);
        if (step === 1 && dryRun && !fixedDryRunId && !createdDryRun) {
            const ok = await runDryRunCreation();
            if (!ok) {
                return;
            }
        }
        setStep((current) => Math.min(STEPS.length - 1, current + 1));
    };

    const back = () => {
        setError(null);
        setStep((current) => Math.max(0, current - 1));
    };

    const submit = async (event: React.FormEvent) => {
        event.preventDefault();
        if (busy || (step >= 2 && blocked)) return;
        setError(null);
        if (step < STEPS.length - 1) {
            await next();
            return;
        }
        for (let index = 0; index < STEPS.length - 1; index += 1) {
            const problem = validateStep(index);
            if (problem) {
                setError(problem);
                setStep(index);
                return;
            }
        }
        if (fixedDryRunId && initialMapping && mappingText.trim() !== initialMapping.trim()) {
            setError({
                detail: 'Mapping changed since the dry run. Re-run the dry run or restore the original mapping; the server enforces the fingerprint.',
                code: 'import_dry_run_mismatch',
            });
            return;
        }
        // In-flow wizard: the final step first creates a full-batch dry run
        // and shows its diff here; the migration run then reuses the dry
        // run's staged files server-side (no re-upload).
        const manualReal = !dryRun && !fixedDryRunId && !createdDryRun && UUID_RE.test(dryRunId.trim());
        const realRun = Boolean(fixedDryRunId || createdDryRun || manualReal);
        const options: Record<string, unknown> = {
            dry_run: !realRun,
            allow_errors: allowErrors,
            backfill,
            suppress_triggers: suppressTriggers,
        };
        if (realRun) {
            options.dry_run_id = fixedDryRunId ?? createdDryRun?.import_id ?? dryRunId.trim();
        }
        if (maxRows.trim()) {
            options.max_rows = Number(maxRows);
        }
        if (!realRun) {
            options.sample_rows = sampleRows.trim() ? Number(sampleRows) : 0;
        }
        const form = new FormData();
        form.append('mapping', new Blob([mappingText], { type: 'application/yaml' }), 'mapping.yaml');
        form.append('options', new Blob([JSON.stringify(options)], { type: 'application/json' }), 'options.json');
        if (!realRun || manualReal) {
            files.forEach((file, index) => {
                form.append('file', file, file.name);
                const declared = fileHashes[file.name];
                if (declared) {
                    form.append(`file_sha256_${index}`, declared);
                }
            });
        }
        const headers: Record<string, string> = {};
        if (idemKey.trim()) {
            headers['Idempotency-Key'] = idemKey.trim();
        }
        if (!realRun) {
            await runDryRunCreation();
            return;
        }
        setBusy(true);
        const result = await apiUpload<ImportJob>('/v1/imports', form, { csrf, quiet: true, headers });
        setBusy(false);
        if (result.ok && result.data) {
            toast.success('Real import created.');
            onOpenChange(false);
            onCreated(result.data);
        } else {
            setError(result.error);
        }
    };

    const applyColumnTarget = (column: string, target: string) => {
        const base = preview?.mapping_json;
        if (!base) return;
        const mapping = JSON.parse(JSON.stringify(base)) as Record<string, unknown>;
        const profile = (mapping.profile ?? {}) as Record<string, unknown>;
        mapping.profile = profile;
        const fromPath = `$.${column}`;
        const identifiers = Array.isArray(profile.identifiers)
            ? (profile.identifiers as Array<Record<string, unknown>>)
            : [];
        profile.identifiers = identifiers.filter((entry) => entry?.from !== fromPath);
        const attributes = (profile.attributes ?? {}) as Record<string, unknown>;
        profile.attributes = attributes;
        for (const key of Object.keys(attributes)) {
            const entry = attributes[key] as Record<string, unknown> | undefined;
            if (entry?.from === fromPath) {
                delete attributes[key];
            }
        }
        if (target === 'skip') {
            // unmapped column: removed above
        } else if (target.startsWith('profile.')) {
            const type = target.slice('profile.'.length);
            (profile.identifiers as Array<Record<string, unknown>>).push({
                type,
                from: fromPath,
                transforms: type === 'email' ? ['trim', 'lowercase'] : ['trim'],
                ...(type === 'external_id' ? { required: true } : {}),
            });
        } else if (target.startsWith('attributes.')) {
            const name = target.slice('attributes.'.length);
            attributes[name] = { from: fromPath, type: 'string', transforms: ['trim'] };
        }
        setMappingText(JSON.stringify(mapping, null, 2));
        setMappingMode('json');
        setPreview(null);
        setError(null);
        setCreatedDryRun(null);
    };

    const body = (
        <>
            {!inline && (
                <DialogHeader>
                    <DialogTitle>{fixedDryRunId ? 'Run real import from dry run' : 'New Migration'}</DialogTitle>
                    <DialogDescription>
                        {fixedDryRunId
                            ? 'Re-select the same files and mapping/options as the dry run; the server enforces the input fingerprint. Changing inputs invalidates the dry run.'
                            : 'Uploads stream server-side with bounded gzip decoding; the browser only samples the first 64 KiB for preview.'}
                    </DialogDescription>
                </DialogHeader>
            )}

            <ImportStepper
                active={step}
                disabledSteps={STEPS.map((_, index) => index).filter(
                    (index) => !wizardStepReachable(step, index) && index !== step,
                )}
                onSelect={(index) => {
                    if (wizardStepReachable(step, index)) setStep(index);
                }}
            />

            <form onSubmit={submit} className="flex flex-col gap-4">
                {step === 0 ? (
                    <div className="flex flex-col gap-4">
                        <div className="grid grid-cols-2 gap-2">
                            {[
                                ['CSV', 'UTF-8 / RFC 4180'],
                                ['NDJSON', 'Streaming lines'],
                            ].map(([label, hint]) => {
                                const active = sourceFormat === label && !presetKey;
                                return (
                                    <button
                                        key={label}
                                        type="button"
                                        aria-pressed={active}
                                        onClick={() => {
                                            setSourceFormat(label);
                                            setPresetKey(null);
                                            setCreatedDryRun(null);
                                        }}
                                        className={cn(
                                            'rounded-md border p-3 text-left transition-colors',
                                            active
                                                ? 'border-2 border-primary bg-primary-tint/40'
                                                : 'border-border bg-card hover:border-primary',
                                        )}
                                    >
                                        <p className="font-heading text-[14px] leading-5 font-semibold text-foreground">
                                            {label}
                                        </p>
                                        <p className="text-[12px] text-muted-foreground">
                                            {active ? 'Selected' : hint}
                                        </p>
                                    </button>
                                );
                            })}
                        </div>
                        <label
                            htmlFor="import-files"
                            onDragOver={(event) => event.preventDefault()}
                            onDrop={(event) => {
                                event.preventDefault();
                                selectFiles(Array.from(event.dataTransfer.files ?? []));
                            }}
                            className="flex cursor-pointer flex-col items-center justify-center gap-2 rounded-md border border-dashed border-border p-6 text-center hover:border-primary"
                        >
                            <span className="font-heading text-[14px] leading-5 font-semibold text-foreground">
                                {files.length > 0
                                    ? files
                                          .map((file) => `${file.name} (${(file.size / (1024 * 1024)).toFixed(1)} MB)`)
                                          .join(', ')
                                    : 'Drop CSV, NDJSON, or .gz files here, or click to select'}
                            </span>
                            <span className="text-[12px] text-muted-foreground tabular-nums">
                                {files.length > 0
                                    ? `${files.length} file(s) selected · browser preview reads first 64 KiB`
                                    : 'Plain CSV or NDJSON, optionally gzip-compressed · streamed server-side'}
                            </span>
                            <input
                                id="import-files"
                                type="file"
                                multiple
                                accept=".csv,.ndjson,.jsonl,.gz,.gzip,text/csv,application/x-ndjson,application/gzip"
                                onChange={(event) => selectFiles(Array.from(event.target.files ?? []))}
                                className="sr-only"
                            />
                        </label>
                        {fixedDryRunId && initialFileNames && initialFileNames.length > 0 ? (
                            <p className="border border-border bg-muted/30 px-3 py-2 text-xs text-muted-foreground">
                                Dry-run files to re-select (same names + bytes):{' '}
                                <span className="font-mono text-foreground">{initialFileNames.join(', ')}</span>
                            </p>
                        ) : null}
                        {files.length > 0 ? (
                            <ul className="flex flex-col divide-y divide-border border border-border">
                                {files.map((file) => (
                                    <li
                                        key={`${file.name}-${file.size}-${file.lastModified}`}
                                        className="flex items-center justify-between gap-3 px-3 py-2 text-xs"
                                    >
                                        <span className="truncate font-mono">{file.name}</span>
                                        <span className="shrink-0 tabular-nums text-muted-foreground">
                                            {file.size.toLocaleString()} bytes
                                            {fileHashes[file.name]
                                                ? ` · SHA-256 ${fileHashes[file.name].slice(0, 12)}…`
                                                : ''}
                                        </span>
                                    </li>
                                ))}
                            </ul>
                        ) : null}
                    </div>
                ) : null}

                {step === 1 ? (
                    <div className="flex flex-col gap-4">
                        <div className="grid gap-4 lg:grid-cols-[minmax(0,1fr)_minmax(0,1fr)]">
                            <div className="flex flex-col gap-3">
                                <div>
                                    <p className="mb-1.5 text-[11px] font-semibold tracking-wide text-muted-foreground uppercase">
                                        Provider preset catalog ({presets.length})
                                    </p>
                                    {presetError ? (
                                        <p className="text-xs text-muted-foreground">{presetError}</p>
                                    ) : (
                                        <div className="max-h-52 overflow-y-auto border border-border p-2">
                                            {groupedPresets.map(([label, items]) => (
                                                <div key={label} className="mb-2 last:mb-0">
                                                    <p className="mb-1 text-[10px] font-semibold tracking-wide text-muted-foreground uppercase">
                                                        {label}
                                                    </p>
                                                    <div className="flex flex-wrap gap-1">
                                                        {items.map((preset) => (
                                                            <Button
                                                                key={preset.key}
                                                                type="button"
                                                                size="xs"
                                                                variant={
                                                                    presetKey === preset.key ? 'default' : 'outline'
                                                                }
                                                                onClick={() => applyPreset(preset)}
                                                                title={preset.key}
                                                                disabled={Boolean(fixedDryRunId)}
                                                            >
                                                                {preset.entity} · {preset.source_format}
                                                            </Button>
                                                        ))}
                                                    </div>
                                                </div>
                                            ))}
                                            {presets.length === 0 && !presetError ? (
                                                <p className="text-xs text-muted-foreground">Loading presets…</p>
                                            ) : null}
                                        </div>
                                    )}
                                </div>
                                <div className="flex items-center justify-between gap-2">
                                    <Field
                                        label="Mapping (YAML/JSON mapping DSL v1)"
                                        htmlFor="import-mapping"
                                        error={fieldMessage(error, 'mapping') ?? error?.detail}
                                        className="flex-1"
                                    >
                                        <div className="mb-1 flex gap-1">
                                            <Button
                                                type="button"
                                                size="xs"
                                                variant={mappingMode === 'yaml' ? 'default' : 'outline'}
                                                onClick={() => switchMappingMode('yaml')}
                                            >
                                                YAML
                                            </Button>
                                            <Button
                                                type="button"
                                                size="xs"
                                                variant={mappingMode === 'json' ? 'default' : 'outline'}
                                                onClick={() => switchMappingMode('json')}
                                            >
                                                JSON round-trip
                                            </Button>
                                        </div>
                                        <Textarea
                                            id="import-mapping"
                                            value={mappingText}
                                            onChange={(event) => {
                                                setMappingText(event.target.value);
                                                setPreview(null);
                                                setCreatedDryRun(null);
                                            }}
                                            rows={14}
                                            spellCheck={false}
                                            className="field-sizing-fixed max-h-96 resize-y font-mono text-xs"
                                        />
                                    </Field>
                                </div>
                            </div>
                            <div className="flex min-w-0 flex-col gap-2 border border-border p-3">
                                <div className="flex items-center justify-between gap-2">
                                    <p className="text-xs font-semibold tracking-wide text-muted-foreground uppercase">
                                        Parsed targets & redacted sample
                                    </p>
                                    {previewBusy ? <Badge variant="secondary">previewing…</Badge> : null}
                                </div>
                                {previewError ? (
                                    <ProblemAlert error={previewError} />
                                ) : preview ? (
                                    <>
                                        <div className="flex flex-wrap gap-1.5 text-[11px]">
                                            <Badge variant="outline">source {preview.source_format ?? '—'}</Badge>
                                            <Badge variant="outline">provider {preview.provider ?? '—'}</Badge>
                                            <Badge variant="secondary">
                                                {preview.rows_mapped ?? 0}/{preview.rows_sampled ?? 0} mapped
                                            </Badge>
                                            <Badge
                                                variant={(preview.rows_skipped ?? 0) > 0 ? 'destructive' : 'secondary'}
                                            >
                                                {preview.rows_skipped ?? 0} skipped
                                            </Badge>
                                            <Badge
                                                variant={
                                                    (preview.unmapped_count ?? 0) > 0 ? 'destructive' : 'secondary'
                                                }
                                            >
                                                {preview.unmapped_count ?? 0} unmapped
                                            </Badge>
                                            <Badge variant={preview.required_ids_ok ? 'default' : 'destructive'}>
                                                required IDs {preview.required_ids_ok ? 'ok' : 'missing'}
                                            </Badge>
                                        </div>
                                        {(preview.unmapped_columns ?? []).length > 0 ? (
                                            <p className="text-[11px] text-muted-foreground">
                                                Unmapped columns:{' '}
                                                <span className="font-mono">
                                                    {preview.unmapped_columns?.join(', ')}
                                                </span>
                                            </p>
                                        ) : null}
                                        {(preview.required_identifiers ?? []).length > 0 ? (
                                            <ul className="flex flex-col gap-1 text-[11px]">
                                                {preview.required_identifiers?.map((entry) => (
                                                    <li
                                                        key={entry.type}
                                                        className="flex items-center justify-between gap-2"
                                                    >
                                                        <span className="font-mono">profile.{entry.type}</span>
                                                        <span
                                                            className={
                                                                entry.required && !entry.present_in_sample
                                                                    ? 'text-destructive'
                                                                    : 'text-muted-foreground'
                                                            }
                                                        >
                                                            {entry.required ? 'required' : 'optional'} ·{' '}
                                                            {entry.present_in_sample
                                                                ? 'present in sample'
                                                                : 'not in sample'}
                                                        </span>
                                                    </li>
                                                ))}
                                            </ul>
                                        ) : null}
                                        <div className="flex flex-wrap items-center justify-between gap-2">
                                            <p className="text-[13px] font-semibold text-foreground">
                                                Field Mapping &amp; Sample Rows
                                            </p>
                                            {(preview.unmapped_count ?? 0) > 0 ? (
                                                <span className="rounded-sm bg-warning-tint px-2 py-1 text-[12px] leading-none text-on-warning-tint">
                                                    {preview.unmapped_count} Unmapped Field
                                                    {preview.unmapped_count === 1 ? '' : 's'}
                                                    {(preview.unmapped_columns ?? []).length > 0
                                                        ? ` (${preview.unmapped_columns?.join(', ')})`
                                                        : ''}
                                                </span>
                                            ) : null}
                                        </div>
                                        <div className="max-h-56 overflow-auto border border-border">
                                            <table className="w-full text-left text-[11px]">
                                                <thead className="bg-surface text-muted-foreground">
                                                    <tr className="h-10 border-b border-border">
                                                        <th className="px-3 font-medium">Source Column</th>
                                                        <th className="px-3 font-medium">Sample Value</th>
                                                        <th className="px-3 font-medium">Open-Engage Target</th>
                                                    </tr>
                                                </thead>
                                                <tbody>
                                                    {(preview.headers && preview.headers.length > 0
                                                        ? preview.headers
                                                        : (preview.selectors ?? [])
                                                              .map((selector) =>
                                                                  typeof selector.source === 'string'
                                                                      ? selector.source.replace(/^\$\./, '')
                                                                      : '',
                                                              )
                                                              .filter(Boolean)
                                                    )
                                                        .slice(0, 30)
                                                        .map((column) => {
                                                            const selector = (preview.selectors ?? []).find(
                                                                (entry) =>
                                                                    entry.source === `$.${column}` ||
                                                                    entry.source === column,
                                                            );
                                                            const currentTarget = selector?.target ?? 'skip';
                                                            const sampleValue = sampleForTarget(
                                                                preview,
                                                                currentTarget,
                                                                selector?.pii,
                                                            );
                                                            const targets = new Set([
                                                                'skip',
                                                                'profile.external_id',
                                                                'profile.email',
                                                                'profile.phone',
                                                                'profile.anonymous_id',
                                                                `attributes.${column}`,
                                                                'attributes.plan',
                                                                currentTarget,
                                                            ]);
                                                            const isUnmapped = (
                                                                preview.unmapped_columns ?? []
                                                            ).includes(column);
                                                            return (
                                                                <tr
                                                                    key={column}
                                                                    className={cn(
                                                                        'h-10 border-t border-border align-middle',
                                                                        isUnmapped && 'bg-warning-tint/30',
                                                                    )}
                                                                >
                                                                    <td className="py-1 pr-2 pl-2 font-mono text-foreground">
                                                                        {column}
                                                                    </td>
                                                                    <td className="max-w-36 truncate py-1 pr-2 font-mono text-muted-foreground">
                                                                        {sampleValue}
                                                                    </td>
                                                                    <td className="py-1">
                                                                        {currentTarget.startsWith('event.') ? (
                                                                            <span
                                                                                className="font-mono"
                                                                                title="Edit event mappings in the mapping editor"
                                                                            >
                                                                                {currentTarget}
                                                                            </span>
                                                                        ) : (
                                                                            <Select value={currentTarget} disabled={Boolean(fixedDryRunId)} onValueChange={(value) =>
                                                                                    applyColumnTarget(
                                                                                        column,
                                                                                        value ?? '',
                                                                                    )
                                                                                }
                                                                                items={Object.fromEntries([...targets].map((target) => [
                                                                                    target,
                                                                                    target === 'skip' ? '-- Skip / Unmapped --' : target === 'profile.external_id' ? 'profile.external_id (Primary Key)' : target,
                                                                                ]))}>
                                                                                <SelectTrigger aria-label={`Target for ${column}`} className="w-56 max-w-full">
                                                                                    <SelectValue />
                                                                                </SelectTrigger>
                                                                                <SelectContent>
                                                                                    {[...targets].map((target) => (
                                                                                        <SelectItem
                                                                                            key={target}
                                                                                            value={target}
                                                                                        >
                                                                                            {target === 'skip'
                                                                                                ? '-- Skip / Unmapped --'
                                                                                                : target ===
                                                                                                    'profile.external_id'
                                                                                                  ? 'profile.external_id (Primary Key)'
                                                                                                  : target}
                                                                                        </SelectItem>
                                                                                    ))}
                                                                                </SelectContent>
                                                                            </Select>
                                                                        )}
                                                                    </td>
                                                                </tr>
                                                            );
                                                        })}
                                                </tbody>
                                            </table>
                                        </div>
                                        {(preview.sample_rows ?? []).length > 0 ? (
                                            <div className="max-h-48 overflow-auto">
                                                <table className="w-full text-left text-[11px]">
                                                    <thead className="text-muted-foreground">
                                                        <tr>
                                                            <th className="pr-2">Row</th>
                                                            <th className="pr-2">Redacted source</th>
                                                            <th>Mapped targets</th>
                                                        </tr>
                                                    </thead>
                                                    <tbody>
                                                        {preview.sample_rows?.map((row, index) => (
                                                            <tr
                                                                key={index}
                                                                className="border-t border-border align-top"
                                                            >
                                                                <td className="py-1 pr-2 tabular-nums">
                                                                    {row.row_number ?? index + 1}
                                                                </td>
                                                                <td className="max-w-44 truncate py-1 pr-2 font-mono text-muted-foreground">
                                                                    {row.redacted_source ?? '—'}
                                                                </td>
                                                                <td className="py-1 font-mono text-[10px]">
                                                                    {row.error
                                                                        ? `${row.error.code ?? 'error'}: ${row.error.message ?? ''}`
                                                                        : [
                                                                              ...(row.identifiers ?? []).map(
                                                                                  (id) => `${id.type}=${id.value}`,
                                                                              ),
                                                                              ...Object.keys(row.attributes ?? {}).map(
                                                                                  (key) => `attributes.${key}`,
                                                                              ),
                                                                              ...(row.events ?? []).map(
                                                                                  (ev) => `event:${ev.type}`,
                                                                              ),
                                                                          ].join(' · ') || '—'}
                                                                </td>
                                                            </tr>
                                                        ))}
                                                    </tbody>
                                                </table>
                                            </div>
                                        ) : (
                                            <p className="text-[11px] text-muted-foreground">
                                                No sample rows yet. Select a file to preview bounded, redacted rows.
                                            </p>
                                        )}
                                        {(preview.errors ?? []).length > 0 ? (
                                            <ul className="max-h-24 overflow-auto text-[11px] text-destructive">
                                                {preview.errors?.slice(0, 8).map((entry, index) => (
                                                    <li key={index}>
                                                        row {entry.row_number ?? '?'}: {entry.code} {entry.message}
                                                    </li>
                                                ))}
                                            </ul>
                                        ) : null}
                                    </>
                                ) : (
                                    <p className="text-xs text-muted-foreground">
                                        Waiting for a valid mapping preview.
                                    </p>
                                )}
                            </div>
                        </div>
                        <section className="border border-border p-3" aria-labelledby="import-run-policy-heading">
                            <h3 id="import-run-policy-heading" className="text-[13px] font-medium text-foreground">
                                Run policy (dry-run &amp; real-run options)
                            </h3>
                            <div className="mt-3 flex flex-col gap-4">
                                <div className="grid grid-cols-1 gap-3 border border-border p-3 sm:grid-cols-2">
                                    <FieldRoot orientation="horizontal" className="items-center gap-2">
                                        <Checkbox
                                            id="import-dry-run"
                                            checked={dryRun}
                                            onCheckedChange={(checked) => {
                                                setDryRun(checked === true);
                                                setCreatedDryRun(null);
                                            }}
                                            disabled={Boolean(fixedDryRunId)}
                                        />
                                        <FieldLabel htmlFor="import-dry-run">
                                            dry_run (preview changes before writing)
                                        </FieldLabel>
                                    </FieldRoot>
                                    <FieldRoot orientation="horizontal" className="items-center gap-2">
                                        <Checkbox
                                            id="import-allow-errors"
                                            checked={allowErrors}
                                            onCheckedChange={(checked) => {
                                                setAllowErrors(checked === true);
                                                setCreatedDryRun(null);
                                            }}
                                        />
                                        <FieldLabel htmlFor="import-allow-errors">allow_errors (continue with invalid rows)</FieldLabel>
                                    </FieldRoot>
                                    <FieldRoot orientation="horizontal" className="items-center gap-2">
                                        <Checkbox
                                            id="import-backfill"
                                            checked={backfill}
                                            onCheckedChange={(checked) => {
                                                setBackfill(checked === true);
                                                setCreatedDryRun(null);
                                            }}
                                        />
                                        <FieldLabel htmlFor="import-backfill">backfill</FieldLabel>
                                    </FieldRoot>
                                    <FieldRoot orientation="horizontal" className="items-center gap-2">
                                        <Checkbox
                                            id="import-suppress-triggers"
                                            checked={suppressTriggers}
                                            onCheckedChange={(checked) => {
                                                setSuppressTriggers(checked === true);
                                                setCreatedDryRun(null);
                                            }}
                                        />
                                        <FieldLabel htmlFor="import-suppress-triggers">suppress_triggers</FieldLabel>
                                    </FieldRoot>
                                </div>
                                {fixedDryRunId ? (
                                    <p className="border border-border bg-muted/30 px-3 py-2 text-xs text-muted-foreground">
                                        Real run source: dry run <span className="font-mono">{fixedDryRunId}</span>.
                                        Dry-run counters are sampled would-counts; real-run counters are complete
                                        measured results. Changed inputs fail the server fingerprint check.
                                    </p>
                                ) : dryRun ? (
                                    <p className="border border-border bg-muted/30 px-3 py-2 text-xs text-muted-foreground">
                                        Dry runs evaluate up to the sample cap (
                                        <code className="font-mono">options.sample_rows</code>) and report measured
                                        created/updated/unchanged/invalid would-counts. They are distinguished from
                                        complete runs on the job page.
                                    </p>
                                ) : null}
                                <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
                                    {!fixedDryRunId ? (
                                        <Field
                                            label="dry_run_id (required for real runs)"
                                            htmlFor="import-dry-run-id"
                                            hint="Use the import id of a completed dry run over the same files and mapping."
                                            error={fieldMessage(error, 'options.dry_run_id') ?? error?.detail}
                                        >
                                            <Input
                                                id="import-dry-run-id"
                                                value={dryRunId}
                                                onChange={(event) => setDryRunId(event.target.value)}
                                                className="font-mono text-xs"
                                                disabled={dryRun}
                                                required={!dryRun}
                                            />
                                        </Field>
                                    ) : null}
                                    <Field
                                        label="max_rows (optional)"
                                        htmlFor="import-max-rows"
                                        hint="Positive integer; caps row processing."
                                        error={fieldMessage(error, 'options.max_rows')}
                                    >
                                        <Input
                                            id="import-max-rows"
                                            type="number"
                                            min={1}
                                            value={maxRows}
                                            onChange={(event) => {
                                                setMaxRows(event.target.value);
                                                setCreatedDryRun(null);
                                            }}
                                        />
                                    </Field>
                                    <Field
                                        label="sample_rows (optional)"
                                        htmlFor="import-sample-rows"
                                        hint="OK-row samples kept on the job."
                                        error={fieldMessage(error, 'options.sample_rows')}
                                    >
                                        <Input
                                            id="import-sample-rows"
                                            type="number"
                                            min={0}
                                            value={sampleRows}
                                            onChange={(event) => {
                                                setSampleRows(event.target.value);
                                                setCreatedDryRun(null);
                                            }}
                                        />
                                    </Field>
                                </div>
                                <Field
                                    label="Idempotency-Key (optional)"
                                    htmlFor="import-idem"
                                    hint="Real runs use this key. The wizard prefixes it with dry-run: for validation. Change the key if inputs change."
                                >
                                    <Input
                                        id="import-idem"
                                        value={idemKey}
                                        onChange={(event) => setIdemKey(event.target.value)}
                                        className="font-mono text-xs"
                                    />
                                </Field>
                                {preview ? (
                                    <div className="flex flex-wrap gap-1.5 border border-border p-2 text-[11px]">
                                        <Badge variant="outline">preview rows {preview.rows_sampled ?? 0}</Badge>
                                        <Badge variant="secondary">mapped {preview.rows_mapped ?? 0}</Badge>
                                        <Badge variant={(preview.rows_skipped ?? 0) > 0 ? 'destructive' : 'secondary'}>
                                            skipped {preview.rows_skipped ?? 0}
                                        </Badge>
                                        <Badge
                                            variant={(preview.unmapped_count ?? 0) > 0 ? 'destructive' : 'secondary'}
                                        >
                                            unmapped {preview.unmapped_count ?? 0}
                                        </Badge>
                                        <Badge variant={preview.required_ids_ok ? 'default' : 'destructive'}>
                                            required IDs {preview.required_ids_ok ? 'ok' : 'missing'}
                                        </Badge>
                                    </div>
                                ) : null}
                            </div>
                        </section>
                    </div>
                ) : null}

                {step === 2 ? (
                    <div className="flex flex-col gap-4">
                        {fixedDryRunId ? (
                            <div className="flex flex-col gap-3">
                                <p className="border border-border bg-muted/30 px-3 py-2 text-xs text-muted-foreground">
                                    Real run source: dry run <span className="font-mono">{fixedDryRunId}</span>. The
                                    dry-run diff was reviewed on the dry-run job page; this run reuses its files,
                                    mapping and policy options (adjustable in Map Fields → Run policy) under the server
                                    fingerprint check.
                                </p>
                                <p className="text-[12px] text-muted-foreground">
                                    Continue to Run &amp; Reconcile to start the real migration with verified inputs.
                                </p>
                            </div>
                        ) : createdDryRun ? (
                            <div className="flex flex-col gap-3">
                                <h3 className="font-heading text-[15px] leading-5 font-semibold text-foreground">
                                    Dry-Run Diff
                                </h3>
                                <DryRunDiffCards job={createdDryRun} />
                                <p className="text-[12px] text-muted-foreground tabular-nums">
                                    Dry run {createdDryRun.import_id.slice(0, 8)} · state {createdDryRun.state} ·{' '}
                                    {(createdDryRun.rows_read ?? 0).toLocaleString()} rows read ·{' '}
                                    {(createdDryRun.rows_ok ?? 0).toLocaleString()} valid
                                </p>
                                {blocked && (
                                    <p
                                        role="status"
                                        className="border border-warning/40 bg-warning-tint px-3 py-2 text-xs text-on-warning-tint"
                                    >
                                        {blocked}
                                    </p>
                                )}
                                {['completed', 'failed'].includes(createdDryRun.state) ? (
                                    <ImportErrorsTable
                                        importId={createdDryRun.import_id}
                                        rows={dryRunErrors}
                                        total={createdDryRun.rows_errored ?? 0}
                                        footerActions={
                                            dryRunErrorsNext ? (
                                                <Button
                                                    type="button"
                                                    variant="outline"
                                                    size="sm"
                                                    className="h-7 text-[12px]"
                                                    onClick={() => setDryRunErrorsCursor(dryRunErrorsNext)}
                                                >
                                                    Next page
                                                </Button>
                                            ) : null
                                        }
                                    />
                                ) : null}
                                <div className="grid grid-cols-1 gap-4 md:grid-cols-3">
                                    <article className="flex flex-col gap-1 rounded-md border border-border bg-card p-4">
                                        <p className="text-[12px] font-medium tracking-wider text-muted-foreground uppercase">
                                            Source Snapshot
                                        </p>
                                        <p className="font-mono text-[13px] text-foreground">
                                            {files.map((file) => file.name).join(', ') || '—'}
                                        </p>
                                        <p className="text-[12px] text-muted-foreground tabular-nums">
                                            {files.reduce((sum, file) => sum + file.size, 0).toLocaleString()} bytes ·{' '}
                                            {(createdDryRun.rows_read ?? 0).toLocaleString()} rows read
                                            {Object.keys(fileHashes).length > 0
                                                ? ` · SHA-256 ${Object.values(fileHashes)[0]?.slice(0, 12)}…`
                                                : ''}
                                        </p>
                                    </article>
                                    <article className="flex flex-col gap-1 rounded-md border border-border bg-card p-4">
                                        <p className="text-[12px] font-medium tracking-wider text-muted-foreground uppercase">
                                            Identity Resolution
                                        </p>
                                        <p className="text-[13px] text-foreground">
                                            {identitySummary(preview?.mapping_json) ?? 'No identifier preview yet'}
                                        </p>
                                        <p className="text-[12px] text-muted-foreground tabular-nums">
                                            {(createdDryRun.profiles_quarantined ?? 0).toLocaleString()} conflicting
                                            records quarantined
                                        </p>
                                    </article>
                                    <article className="flex flex-col gap-1 rounded-md border border-border bg-card p-4">
                                        <p className="text-[12px] font-medium tracking-wider text-muted-foreground uppercase">
                                            Consent &amp; Suppression
                                        </p>
                                        <p className="text-[13px] text-foreground tabular-nums">
                                            {consentSummary(preview?.mapping_json) ??
                                                'No consent mapping in this preview'}
                                        </p>
                                        <p className="text-[12px] text-muted-foreground">
                                            Unknown consent values are routed to the DLQ.
                                        </p>
                                    </article>
                                </div>
                                <div className="flex flex-wrap items-center gap-2">
                                    <Button
                                        type="button"
                                        variant="outline"
                                        size="sm"
                                        disabled={busy}
                                        onClick={() => {
                                            setCreatedDryRun(null);
                                            setDryRunErrorsCursor(null);
                                            setStep(1);
                                        }}
                                    >
                                        Start over
                                    </Button>
                                </div>
                            </div>
                        ) : (
                            <div className="flex flex-col gap-3 border border-border p-4">
                                <h3 className="font-heading text-[15px] leading-5 font-semibold text-foreground">
                                    Dry-Run Diff
                                </h3>
                                <p className="text-[12px] text-muted-foreground">
                                    No dry run yet. Run the full dry run to load the actual diff (new / merged /
                                    unchanged / invalid) here before starting the migration.
                                </p>
                                <div>
                                    <Button
                                        type="button"
                                        size="sm"
                                        disabled={busy}
                                        onClick={() => void runDryRunCreation()}
                                    >
                                        {busy ? 'Running dry run…' : 'Run dry run'}
                                    </Button>
                                </div>
                            </div>
                        )}
                    </div>
                ) : null}

                {step === 3 ? (
                    <div className="flex flex-col gap-3">
                        {createdDryRun ? (
                            <div className="flex flex-col gap-2 border border-border p-3 text-[12px]">
                                <p className="tabular-nums text-muted-foreground">
                                    Dry run {createdDryRun.import_id.slice(0, 8)} · state {createdDryRun.state} ·{' '}
                                    {(createdDryRun.rows_ok ?? 0).toLocaleString()} valid ·{' '}
                                    {(createdDryRun.rows_errored ?? 0).toLocaleString()} invalid — diff reviewed in
                                    Dry-Run Diff.
                                </p>
                            </div>
                        ) : null}
                        <div className="border border-border">
                            <dl className="divide-y divide-border text-xs">
                                <div className="flex justify-between gap-3 px-3 py-2">
                                    <dt className="text-muted-foreground">Files</dt>
                                    <dd className="text-right font-mono">
                                        {files.map((file) => file.name).join(', ') || '—'}
                                    </dd>
                                </div>
                                <div className="flex justify-between gap-3 px-3 py-2">
                                    <dt className="text-muted-foreground">Mode</dt>
                                    <dd>
                                        <Badge variant={createdDryRun || !dryRun ? 'default' : 'secondary'}>
                                            {createdDryRun || !dryRun
                                                ? 'complete run & reconcile'
                                                : 'dry-run sample diff'}
                                        </Badge>
                                    </dd>
                                </div>
                                {createdDryRun || !dryRun ? (
                                    <div className="flex justify-between gap-3 px-3 py-2">
                                        <dt className="text-muted-foreground">dry_run_id</dt>
                                        <dd className="break-all text-right font-mono">
                                            {createdDryRun?.import_id ?? (dryRunId || '—')}
                                        </dd>
                                    </div>
                                ) : null}
                                <div className="flex justify-between gap-3 px-3 py-2">
                                    <dt className="text-muted-foreground">Flags</dt>
                                    <dd className="text-right">
                                        {[
                                            allowErrors ? 'allow_errors' : null,
                                            backfill ? 'backfill' : null,
                                            suppressTriggers ? 'suppress_triggers' : null,
                                        ]
                                            .filter(Boolean)
                                            .join(', ') || 'defaults'}
                                    </dd>
                                </div>
                                <div className="flex justify-between gap-3 px-3 py-2">
                                    <dt className="text-muted-foreground">Limits</dt>
                                    <dd className="text-right font-mono">
                                        max_rows {maxRows.trim() || '—'} · sample_rows {sampleRows.trim() || '—'}
                                    </dd>
                                </div>
                                {idemKey.trim() ? (
                                    <div className="flex justify-between gap-3 px-3 py-2">
                                        <dt className="text-muted-foreground">Idempotency-Key</dt>
                                        <dd className="break-all text-right font-mono">{idemKey}</dd>
                                    </div>
                                ) : null}
                                <div className="flex justify-between gap-3 px-3 py-2">
                                    <dt className="text-muted-foreground">Mapping format</dt>
                                    <dd className="font-mono uppercase">{mappingMode}</dd>
                                </div>
                                <div className="flex justify-between gap-3 px-3 py-2">
                                    <dt className="text-muted-foreground">Source fingerprint</dt>
                                    <dd className="break-all text-right font-mono">
                                        {files.length > 0
                                            ? files
                                                  .map(
                                                      (file) =>
                                                          `${file.name}: ${fileHashes[file.name]?.slice(0, 12) ?? 'computing'}…`,
                                                  )
                                                  .join(' · ')
                                            : '—'}
                                    </dd>
                                </div>
                                {createdDryRun ? (
                                    <div className="flex justify-between gap-3 px-3 py-2">
                                        <dt className="text-muted-foreground">Dry-run valid rows</dt>
                                        <dd className="text-right tabular-nums">
                                            {(createdDryRun.rows_ok ?? 0).toLocaleString()} valid ·{' '}
                                            {(createdDryRun.rows_errored ?? 0).toLocaleString()} invalid
                                        </dd>
                                    </div>
                                ) : null}
                                <div className="flex justify-between gap-3 px-3 py-2">
                                    <dt className="text-muted-foreground">Identity</dt>
                                    <dd className="text-right">{identitySummary(preview?.mapping_json) ?? '—'}</dd>
                                </div>
                            </dl>
                        </div>
                        <p className="text-xs text-muted-foreground">
                            {dryRun && !createdDryRun
                                ? 'A dry run writes nothing and produces a sampled, redacted validation diff. Use its import id to start the real run.'
                                : 'The real run writes profiles and events, then reconciles measured totals. Keep the original files and mapping unchanged for fingerprint verification.'}
                        </p>
                    </div>
                ) : null}

                <ProblemAlert error={error} />

                <DialogFooter className="flex-row flex-wrap justify-between gap-2 sm:justify-between">
                    <div className="flex items-center gap-2">
                        {step > 0 ? (
                            <Button type="button" variant="outline" onClick={back} disabled={busy}>
                                Back
                            </Button>
                        ) : (
                            <Button type="button" variant="outline" onClick={() => onOpenChange(false)} disabled={busy}>
                                Cancel
                            </Button>
                        )}
                    </div>
                    <div className="flex items-center gap-2">
                        {step > 0 ? (
                            <Button type="button" variant="ghost" onClick={() => onOpenChange(false)} disabled={busy}>
                                Cancel
                            </Button>
                        ) : null}
                        {step < STEPS.length - 1 ? (
                            <Button type="submit" disabled={busy || (step === 2 && Boolean(blocked))}>
                                {busy
                                    ? 'Uploading…'
                                    : step === 1 && dryRun && !createdDryRun
                                      ? 'Run dry run'
                                      : 'Continue'}
                            </Button>
                        ) : (
                            <Button type="submit" disabled={busy || Boolean(blocked)}>
                                {busy
                                    ? 'Uploading…'
                                    : createdDryRun
                                      ? createdDryRun.state === 'completed'
                                          ? `Run Migration (${(createdDryRun.rows_ok ?? 0).toLocaleString()} valid)`
                                          : 'Dry run running…'
                                      : fixedDryRunId
                                        ? 'Create real import'
                                        : dryRun
                                          ? 'Run dry run'
                                          : 'Create real import'}
                            </Button>
                        )}
                    </div>
                </DialogFooter>
            </form>
        </>
    );

    if (inline) {
        return (
            <section aria-label="Imports wizard" className="flex flex-col gap-4">
                {body}
            </section>
        );
    }

    return (
        <Dialog open={open} onOpenChange={onOpenChange}>
            <DialogContent className="sm:max-w-4xl">{body}</DialogContent>
        </Dialog>
    );
}
