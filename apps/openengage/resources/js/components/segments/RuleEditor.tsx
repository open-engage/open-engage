import * as React from 'react';

import { BracketsCurlyIcon, SquaresFourIcon, WarningCircleIcon } from '@phosphor-icons/react';

import { Alert, AlertDescription, AlertTitle } from '../ui/alert';
import { ToggleGroup, ToggleGroupItem } from '../ui/toggle-group';
import { JsonEditor } from '../forms';
import { summarizeDraft } from '../../lib/segmentRule/model';
import type { SegmentCatalog } from '../../lib/segmentRule/model';
import { RuleBuilder } from './RuleBuilder';
import type { RuleComposer, RuleEditorMode } from '../../lib/segmentRule/useRuleComposer';

export interface RuleEditorProps {
    composer: RuleComposer;
    disabled?: boolean;
    catalog?: SegmentCatalog | null;
    retentionDays?: number;
}

const MODES: Array<{ value: RuleEditorMode; label: string }> = [
    { value: 'visual', label: 'Visual builder' },
    { value: 'json', label: 'JSON' },
];

/**
 * Segment rule editor: visual query builder by default, with a synced raw
 * Rule IR v1 JSON view for advanced edits, plus a live human-readable summary.
 */
export function RuleEditor({ composer, disabled = false, catalog = null, retentionDays }: RuleEditorProps) {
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
        <div className="flex flex-col gap-3">
            <div className="flex flex-wrap items-center justify-between gap-2">
                <ToggleGroup
                    aria-label="Rule editor mode"
                    value={[composer.mode]}
                    onValueChange={(next) => {
                        const selected = next[0];
                        if (!selected) {
                            return;
                        }
                        if (selected === 'visual' && visualDisabled) {
                            return;
                        }
                        composer.setMode(selected as RuleEditorMode);
                    }}
                    variant="outline"
                    size="sm"
                    spacing={0}
                >
                    {MODES.map((entry) => (
                        <ToggleGroupItem
                            key={entry.value}
                            value={entry.value}
                            disabled={entry.value === 'visual' ? visualDisabled : disabled}
                            title={
                                entry.value === 'visual' && visualDisabled && !disabled
                                    ? 'This rule uses Rule IR features outside the visual builder.'
                                    : undefined
                            }
                        >
                            {entry.value === 'visual' ? (
                                <SquaresFourIcon data-icon="inline-start" aria-hidden="true" />
                            ) : (
                                <BracketsCurlyIcon data-icon="inline-start" aria-hidden="true" />
                            )}
                            {entry.label}
                        </ToggleGroupItem>
                    ))}
                </ToggleGroup>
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
                    catalog={catalog}
                    retentionDays={retentionDays}
                />
            ) : (
                <div className="flex flex-col gap-2">
                    <JsonEditor
                        id={`${editorId}-json`}
                        value={composer.jsonText}
                        onChange={composer.onJsonChange}
                        rows={14}
                        error={composer.jsonError}
                        ariaLabel="Rule (JSON, Rule IR v1)"
                    />
                    {unsupportedJson ? (
                        <p className="border bg-muted/30 px-3 py-2 text-xs text-muted-foreground">
                            This rule uses Rule IR features outside the visual builder. It will be saved exactly as
                            written and validated by the server.
                        </p>
                    ) : null}
                    {jsonIssues.length > 0 ? (
                        <Alert variant="destructive">
                            <WarningCircleIcon aria-hidden="true" />
                            <AlertTitle>Fix these rule issues before saving</AlertTitle>
                            <AlertDescription>
                                <ul className="mt-1 flex list-disc flex-col gap-0.5 pl-4 text-xs">
                                    {jsonIssues.map((message) => (
                                        <li key={message}>{message}</li>
                                    ))}
                                </ul>
                            </AlertDescription>
                        </Alert>
                    ) : null}
                </div>
            )}

            <div className="border bg-muted/30 px-3 py-2">
                <p className="text-[11px] font-semibold tracking-wide text-muted-foreground uppercase">Reads as</p>
                <p className="mt-0.5 text-sm leading-relaxed">
                    {unsupportedJson
                        ? 'Saved as raw Rule IR JSON; the server validates this shape.'
                        : summarizeDraft(composer.draft)}
                </p>
            </div>
        </div>
    );
}
