import * as React from 'react';

import { WarningCircleIcon } from '@phosphor-icons/react';

import { Alert, AlertDescription, AlertTitle } from './ui/alert';
import { Button } from './ui/button';
import { Field as FieldRoot, FieldDescription, FieldError, FieldLabel } from './ui/field';
import { Textarea } from './ui/textarea';
import type { ApiErrorInfo } from '../lib/api';

/** Label + control + hint/error wrapper for dialog and inline forms. */
export function Field({
    label,
    htmlFor,
    hint,
    error,
    children,
    className,
}: {
    label: React.ReactNode;
    htmlFor?: string;
    hint?: React.ReactNode;
    error?: string | null;
    children: React.ReactNode;
    className?: string;
}) {
    return (
        <FieldRoot data-invalid={error ? true : undefined} className={className}>
            <FieldLabel htmlFor={htmlFor}>{label}</FieldLabel>
            {children}
            {error ? (
                <FieldError>{error}</FieldError>
            ) : hint ? (
                <FieldDescription>{hint}</FieldDescription>
            ) : null}
        </FieldRoot>
    );
}

/** Message for one field from a Problem Details `errors[]` array. */
export function fieldMessage(error: ApiErrorInfo | null | undefined, field: string): string | null {
    return error?.errors?.find((entry) => entry.field === field)?.message ?? null;
}

/** Inline Problem Details (detail + per-field errors) for dialog forms. */
export function ProblemAlert({ error }: { error?: ApiErrorInfo | null }) {
    if (!error) {
        return null;
    }
    const detail = error.detail ?? error.title ?? 'The request failed.';
    const fields = (error.errors ?? []).filter(
        (entry) => entry.message && entry.message !== detail,
    );
    return (
        <Alert variant="destructive">
            <WarningCircleIcon aria-hidden="true" />
            <AlertTitle>{detail}</AlertTitle>
            <AlertDescription>
                {error.code ? <p className="font-mono text-xs opacity-80">{error.code}</p> : null}
                {fields.length > 0 ? (
                    <ul className="mt-1 flex list-disc flex-col gap-0.5 pl-4 text-xs">
                        {fields.map((entry, index) => (
                            <li key={`${entry.field ?? ''}-${index}`}>
                                {entry.field ? <code className="font-mono">{entry.field}</code> : null}{' '}
                                {entry.message}
                            </li>
                        ))}
                    </ul>
                ) : null}
            </AlertDescription>
        </Alert>
    );
}

export type JsonParseResult =
    | { ok: true; value: unknown }
    | { ok: false; error: string };

export function parseJsonText(text: string): JsonParseResult {
    const trimmed = text.trim();
    if (trimmed === '') {
        return { ok: false, error: 'JSON is empty.' };
    }
    try {
        return { ok: true, value: JSON.parse(trimmed) as unknown };
    } catch (error) {
        return { ok: false, error: error instanceof Error ? error.message : 'Invalid JSON.' };
    }
}

/** Parse a JSON object; returns null for invalid or non-object input. */
export function parseJsonObject(text: string): Record<string, unknown> | null {
    const result = parseJsonText(text);
    if (!result.ok) {
        return null;
    }
    if (result.value === null || typeof result.value !== 'object' || Array.isArray(result.value)) {
        return null;
    }
    return result.value as Record<string, unknown>;
}

/** Monospace textarea for JSON documents with a local parse check and formatter. */
export function JsonEditor({
    id,
    value,
    onChange,
    rows = 12,
    error,
    placeholder,
    ariaLabel,
}: {
    id: string;
    value: string;
    onChange: (value: string) => void;
    rows?: number;
    error?: string | null;
    placeholder?: string;
    ariaLabel?: string;
}) {
    const handleFormat = () => {
        const parsed = parseJsonText(value);
        if (parsed.ok) {
            onChange(JSON.stringify(parsed.value, null, 2));
        }
    };
    return (
        <div className="flex flex-col gap-1.5">
            <Textarea
                id={id}
                aria-label={ariaLabel}
                value={value}
                onChange={(event) => onChange(event.target.value)}
                rows={rows}
                spellCheck={false}
                placeholder={placeholder}
                aria-invalid={error ? true : undefined}
                className="resize-y font-mono text-xs"
            />
            <div className="flex items-center justify-between gap-2">
                {error ? (
                    <p role="alert" className="text-xs text-destructive">
                        {error}
                    </p>
                ) : (
                    <span />
                )}
                <Button type="button" variant="ghost" size="sm" onClick={handleFormat}>
                    Format JSON
                </Button>
            </div>
        </div>
    );
}
