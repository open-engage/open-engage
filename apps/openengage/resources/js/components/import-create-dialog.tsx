import * as React from 'react';

import { toast } from '../lib/toast';

import { apiUpload } from '../lib/api';
import type { ApiErrorInfo } from '../lib/api';
import { IMPORT_MAPPING_TEMPLATE } from '../lib/templates';
import type { ImportJob } from '../lib/types';
import { Button } from './ui/button';
import {
    Dialog,
    DialogContent,
    DialogDescription,
    DialogFooter,
    DialogHeader,
    DialogTitle,
} from './ui/dialog';
import { Input } from './ui/input';
import { Textarea } from './ui/textarea';
import { Checkbox } from './ui/checkbox';
import { Field as FieldRoot, FieldLabel } from './ui/field';
import { Field, ProblemAlert, fieldMessage } from './forms';

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export function ImportCreateDialog({
    open,
    onOpenChange,
    csrf,
    fixedDryRunId,
    onCreated,
}: {
    open: boolean;
    onOpenChange: (open: boolean) => void;
    csrf: string | null;
    /** When set, the dialog creates a real run tied to this completed dry run. */
    fixedDryRunId?: string | null;
    onCreated: (job: ImportJob) => void;
}) {
    const [files, setFiles] = React.useState<File[]>([]);
    const [mappingText, setMappingText] = React.useState(IMPORT_MAPPING_TEMPLATE);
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

    React.useEffect(() => {
        if (open) {
            setFiles([]);
            setMappingText(IMPORT_MAPPING_TEMPLATE);
            setDryRun(fixedDryRunId ? false : true);
            setDryRunId(fixedDryRunId ?? '');
            setAllowErrors(false);
            setBackfill(true);
            setSuppressTriggers(true);
            setMaxRows('');
            setSampleRows('');
            setIdemKey('');
            setError(null);
        }
    }, [open, fixedDryRunId]);

    const submit = async (event: React.FormEvent) => {
        event.preventDefault();
        setError(null);
        if (files.length === 0) {
            setError({ detail: 'At least one CSV or NDJSON file is required.', code: 'invalid_payload' });
            return;
        }
        if (!mappingText.trim()) {
            setError({ detail: 'Mapping is required (YAML or JSON).', code: 'invalid_payload' });
            return;
        }
        if (!dryRun && !UUID_RE.test(dryRunId.trim())) {
            setError({ detail: 'A real run requires a completed dry_run_id (uuid).', code: 'invalid_payload' });
            return;
        }
        const options: Record<string, unknown> = {
            dry_run: dryRun,
            allow_errors: allowErrors,
            backfill,
            suppress_triggers: suppressTriggers,
        };
        if (!dryRun) {
            options.dry_run_id = dryRunId.trim();
        }
        if (maxRows.trim()) {
            const n = Number(maxRows);
            if (!Number.isInteger(n) || n < 1) {
                setError({ detail: 'max_rows must be a positive integer.', code: 'invalid_payload' });
                return;
            }
            options.max_rows = n;
        }
        if (sampleRows.trim()) {
            const n = Number(sampleRows);
            if (!Number.isInteger(n) || n < 0) {
                setError({ detail: 'sample_rows must be a non-negative integer.', code: 'invalid_payload' });
                return;
            }
            options.sample_rows = n;
        }
        const form = new FormData();
        form.append('mapping', new Blob([mappingText], { type: 'application/yaml' }), 'mapping.yaml');
        form.append(
            'options',
            new Blob([JSON.stringify(options)], { type: 'application/json' }),
            'options.json',
        );
        for (const file of files) {
            form.append('file', file, file.name);
        }
        const headers: Record<string, string> = {};
        if (idemKey.trim()) {
            headers['Idempotency-Key'] = idemKey.trim();
        }
        setBusy(true);
        const result = await apiUpload<ImportJob>('/v1/imports', form, { csrf, quiet: true, headers });
        setBusy(false);
        if (result.ok && result.data) {
            toast.success(dryRun ? 'Dry-run import created.' : 'Real import created.');
            onOpenChange(false);
            onCreated(result.data);
        } else {
            setError(result.error);
        }
    };

    return (
        <Dialog open={open} onOpenChange={onOpenChange}>
            <DialogContent className="sm:max-w-3xl">
                <DialogHeader>
                    <DialogTitle>{fixedDryRunId ? 'Start real import from dry run' : 'New import'}</DialogTitle>
                    <DialogDescription>
                        {fixedDryRunId
                            ? 'Re-select the same files and mapping as the dry run. The server verifies the input fingerprint against dry_run_id.'
                            : 'Upload CSV/NDJSON files with a mapping DSL (YAML/JSON). Start with dry_run=true to validate before committing data.'}
                    </DialogDescription>
                </DialogHeader>
                <form onSubmit={submit} className="space-y-4">
                    <Field label="Files (CSV or NDJSON, one or more)" htmlFor="import-files" error={fieldMessage(error, 'file')}>
                        <Input
                            id="import-files"
                            type="file"
                            multiple
                            accept=".csv,.ndjson,.jsonl,text/csv,application/x-ndjson"
                            onChange={(event) => setFiles(Array.from(event.target.files ?? []))}
                        />
                        {files.length > 0 ? (
                            <p className="text-xs text-muted-foreground">
                                {files.map((f) => `${f.name} (${f.size.toLocaleString()} bytes)`).join(', ')}
                            </p>
                        ) : null}
                    </Field>
                    <Field
                        label="Mapping (YAML or JSON, mapping DSL v1)"
                        htmlFor="import-mapping"
                        hint="Identifiers, attributes (PII flagged), events, dedupe, chunking, error handling and parity checks."
                        error={fieldMessage(error, 'mapping')}
                    >
                        <Textarea
                            id="import-mapping"
                            value={mappingText}
                            onChange={(event) => setMappingText(event.target.value)}
                            rows={10}
                            spellCheck={false}
                            className="resize-y font-mono text-xs"
                        />
                    </Field>
                    <div className="grid grid-cols-1 gap-3 border p-3 sm:grid-cols-2">
                        <FieldRoot orientation="horizontal" className="items-center gap-2">
                            <Checkbox
                                id="import-dry-run"
                                checked={dryRun}
                                onCheckedChange={(checked) => setDryRun(checked === true)}
                                disabled={Boolean(fixedDryRunId)}
                            />
                            <FieldLabel htmlFor="import-dry-run">
                                dry_run (no writes; produces a pass/fail report)
                            </FieldLabel>
                        </FieldRoot>
                        <FieldRoot orientation="horizontal" className="items-center gap-2">
                            <Checkbox
                                id="import-allow-errors"
                                checked={allowErrors}
                                onCheckedChange={(checked) => setAllowErrors(checked === true)}
                            />
                            <FieldLabel htmlFor="import-allow-errors">
                                allow_errors (real run proceeds even if dry run failed)
                            </FieldLabel>
                        </FieldRoot>
                        <FieldRoot orientation="horizontal" className="items-center gap-2">
                            <Checkbox
                                id="import-backfill"
                                checked={backfill}
                                onCheckedChange={(checked) => setBackfill(checked === true)}
                            />
                            <FieldLabel htmlFor="import-backfill">
                                backfill (accept historical timestamps)
                            </FieldLabel>
                        </FieldRoot>
                        <FieldRoot orientation="horizontal" className="items-center gap-2">
                            <Checkbox
                                id="import-suppress"
                                checked={suppressTriggers}
                                onCheckedChange={(checked) => setSuppressTriggers(checked === true)}
                            />
                            <FieldLabel htmlFor="import-suppress">
                                suppress_triggers (no journey triggers during import)
                            </FieldLabel>
                        </FieldRoot>
                    </div>
                    {!dryRun ? (
                        <Field
                            label="dry_run_id"
                            htmlFor="import-dry-run-id"
                            hint="import_id of a completed dry_run=true import over the same files and mapping."
                            error={fieldMessage(error, 'options.dry_run_id') ?? fieldMessage(error, 'dry_run_id')}
                        >
                            <Input
                                id="import-dry-run-id"
                                value={dryRunId}
                                onChange={(event) => setDryRunId(event.target.value)}
                                readOnly={Boolean(fixedDryRunId)}
                                placeholder="00000000-0000-0000-0000-000000000000"
                                className="font-mono text-xs"
                                required
                            />
                        </Field>
                    ) : null}
                    <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
                        <Field label="max_rows (optional)" htmlFor="import-max-rows" hint="Stop with an error past this many rows." error={fieldMessage(error, 'options.max_rows')}>
                            <Input id="import-max-rows" type="number" min={1} value={maxRows} onChange={(event) => setMaxRows(event.target.value)} />
                        </Field>
                        <Field label="sample_rows (optional)" htmlFor="import-sample-rows" hint="OK-row samples kept on the job." error={fieldMessage(error, 'options.sample_rows')}>
                            <Input id="import-sample-rows" type="number" min={0} value={sampleRows} onChange={(event) => setSampleRows(event.target.value)} />
                        </Field>
                    </div>
                    <Field label="Idempotency-Key (optional)" htmlFor="import-idem" hint="Same key + same inputs returns the existing import instead of creating a duplicate.">
                        <Input id="import-idem" value={idemKey} onChange={(event) => setIdemKey(event.target.value)} className="font-mono text-xs" />
                    </Field>
                    <ProblemAlert error={error} />
                    <DialogFooter>
                        <Button type="button" variant="outline" onClick={() => onOpenChange(false)} disabled={busy}>
                            Cancel
                        </Button>
                        <Button type="submit" disabled={busy || files.length === 0}>
                            {busy ? 'Uploading…' : dryRun ? 'Create dry run' : 'Create real import'}
                        </Button>
                    </DialogFooter>
                </form>
            </DialogContent>
        </Dialog>
    );
}
