import * as React from 'react';

import { Blocks, Braces } from 'lucide-react';

import { JsonEditor } from '../forms';
import { cn } from '../../lib/utils';
import { summarizeDraft } from '../../lib/segmentRule/model';
import { RuleBuilder } from './RuleBuilder';
import type { RuleComposer, RuleEditorMode } from '../../lib/segmentRule/useRuleComposer';

export interface RuleEditorProps {
    composer: RuleComposer;
    disabled?: boolean;
}

const MODES: Array<{ value: RuleEditorMode; label: string }> = [
    { value: 'visual', label: 'Visual builder' },
    { value: 'json', label: 'JSON' },
];

/**
 * Segment rule editor: visual query builder by default, with a synced raw
 * Rule IR v1 JSON view for advanced edits, plus a live human-readable summary.
 */
export function RuleEditor({ composer, disabled = false }: RuleEditorProps) {
    const editorId = React.useId();
    const jsonIssues = React.useMemo(() => {
        const seen = new Set<string>();
        const messages: string[] = [];
        for (const issue of composer.issues) {
            if (!seen.has(issue.message)) {
                seen.add(issue.message);
                messages.push(issue.message);
            }
        }
        return messages;
    }, [composer.issues]);
    const unsupportedJson = composer.mode === 'json' && !composer.jsonSupported && composer.jsonError === null;
    const visualDisabled = disabled || (composer.mode === 'json' && !composer.jsonSupported);

    return (
        <div className="space-y-3">
            <div className="flex flex-wrap items-center justify-between gap-2">
                <div
                    role="group"
                    aria-label="Rule editor mode"
                    className="inline-flex rounded-md border border-input bg-background p-0.5 shadow-sm"
                >
                    {MODES.map((entry) => {
                        const active = composer.mode === entry.value;
                        return (
                            <button
                                key={entry.value}
                                type="button"
                                aria-pressed={active}
                                disabled={entry.value === 'visual' ? visualDisabled : disabled}
                                title={
                                    entry.value === 'visual' && visualDisabled && !disabled
                                        ? 'This rule uses Rule IR features outside the visual builder.'
                                        : undefined
                                }
                                onClick={() => composer.setMode(entry.value)}
                                className={cn(
                                    'inline-flex items-center gap-1.5 rounded px-2.5 py-1 text-xs font-medium transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring disabled:opacity-50',
                                    active
                                        ? 'bg-primary text-primary-foreground shadow-sm'
                                        : 'text-muted-foreground hover:text-foreground',
                                )}
                            >
                                {entry.value === 'visual' ? (
                                    <Blocks className="h-3.5 w-3.5" aria-hidden="true" />
                                ) : (
                                    <Braces className="h-3.5 w-3.5" aria-hidden="true" />
                                )}
                                {entry.label}
                            </button>
                        );
                    })}
                </div>
                <span className="text-xs text-muted-foreground">
                    {composer.mode === 'visual'
                        ? 'Build with controls, or switch to JSON for Rule IR v1.'
                        : 'Advanced: edit Rule IR v1 JSON directly.'}
                </span>
            </div>

            {composer.mode === 'visual' ? (
                <RuleBuilder
                    root={composer.draft}
                    onChange={composer.setDraft}
                    issues={composer.issues}
                    disabled={disabled}
                />
            ) : (
                <div className="space-y-2">
                    <JsonEditor
                        id={`${editorId}-json`}
                        value={composer.jsonText}
                        onChange={composer.onJsonChange}
                        rows={14}
                        error={composer.jsonError}
                        ariaLabel="Rule (JSON, Rule IR v1)"
                    />
                    {unsupportedJson ? (
                        <p className="rounded-md border bg-muted/30 px-3 py-2 text-xs text-muted-foreground">
                            This rule uses Rule IR features outside the visual builder. It will be saved exactly as
                            written and validated by the server.
                        </p>
                    ) : null}
                    {jsonIssues.length > 0 ? (
                        <div
                            role="alert"
                            className="rounded-md border border-destructive/40 bg-destructive/5 px-3 py-2 text-xs text-destructive"
                        >
                            <p className="font-medium">Fix these rule issues before saving:</p>
                            <ul className="mt-1 list-disc space-y-0.5 pl-4">
                                {jsonIssues.map((message) => (
                                    <li key={message}>{message}</li>
                                ))}
                            </ul>
                        </div>
                    ) : null}
                </div>
            )}

            <div className="rounded-md border bg-muted/30 px-3 py-2">
                <p className="text-[11px] font-medium uppercase tracking-wide text-muted-foreground">Reads as</p>
                <p className="mt-0.5 text-sm leading-relaxed">
                    {unsupportedJson
                        ? 'Saved as raw Rule IR JSON; the server validates this shape.'
                        : summarizeDraft(composer.draft)}
                </p>
            </div>
        </div>
    );
}
