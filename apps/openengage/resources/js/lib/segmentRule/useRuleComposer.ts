import * as React from 'react';

import { buildRule, defaultRuleDraft, parseRule, serializeDraft, validateDraft } from './model';
import type { BuildResult, GroupDraft, RuleIssue, RuleJson } from './model';

export type RuleEditorMode = 'visual' | 'json';

export type RuleBuildOutcome =
    | Extract<BuildResult, { ok: true }>
    | { ok: false; issues: RuleIssue[]; jsonError?: string };

export type ParsedJsonRule = { ok: true; raw: RuleJson; draft: GroupDraft | null } | { ok: false; error: string };

/**
 * Parses raw JSON text for the JSON mode. `draft` is null when the document is
 * a JSON object that the visual builder does not model (exotic Rule IR shapes);
 * those are still valid to save as-is and are validated by the server.
 */
export function parseJsonRule(text: string): ParsedJsonRule {
    let raw: unknown;
    try {
        raw = JSON.parse(text);
    } catch (error) {
        return {
            ok: false,
            error: `Invalid JSON: ${error instanceof Error ? error.message : 'parse error'}`,
        };
    }
    if (raw === null || typeof raw !== 'object' || Array.isArray(raw)) {
        return { ok: false, error: 'Rule must be a JSON object.' };
    }
    return { ok: true, raw: raw as RuleJson, draft: parseRule(raw) };
}

interface ComposerState {
    draft: GroupDraft;
    mode: RuleEditorMode;
    jsonText: string;
    jsonError: string | null;
    jsonSupported: boolean;
    attempted: boolean;
}

function initState(initialRule?: unknown): ComposerState {
    const parsed = initialRule === undefined ? null : parseRule(initialRule);
    if (initialRule !== undefined && parsed === null) {
        return {
            draft: defaultRuleDraft(),
            mode: 'json',
            jsonText: JSON.stringify(initialRule, null, 2),
            jsonError: null,
            jsonSupported: false,
            attempted: false,
        };
    }
    const draft = parsed ?? defaultRuleDraft();
    return {
        draft,
        mode: 'visual',
        jsonText: JSON.stringify(serializeDraft(draft), null, 2),
        jsonError: null,
        jsonSupported: true,
        attempted: false,
    };
}

export interface RuleComposer {
    draft: GroupDraft;
    mode: RuleEditorMode;
    jsonText: string;
    jsonError: string | null;
    /** False when JSON mode holds a rule the visual builder cannot represent. */
    jsonSupported: boolean;
    attempted: boolean;
    issues: RuleIssue[];
    setDraft: (next: GroupDraft) => void;
    setMode: (next: RuleEditorMode) => void;
    onJsonChange: (text: string) => void;
    reset: (rule?: unknown) => void;
    build: () => RuleBuildOutcome;
}

/**
 * State controller for the segment rule editor: keeps the visual draft and
 * the raw JSON text in sync, and exposes a single `build()` used by save and
 * validate actions so both modes go through identical validation.
 */
export function useRuleComposer(initialRule?: unknown, retentionDays?: number): RuleComposer {
    const [state, setState] = React.useState<ComposerState>(() => initState(initialRule));

    const setDraft = React.useCallback((next: GroupDraft) => {
        setState((prev) => ({ ...prev, draft: next }));
    }, []);

    const setMode = React.useCallback((next: RuleEditorMode) => {
        setState((prev) => {
            if (prev.mode === next) {
                return prev;
            }
            if (next === 'json') {
                return {
                    ...prev,
                    mode: 'json',
                    jsonText: JSON.stringify(serializeDraft(prev.draft), null, 2),
                    jsonError: null,
                    jsonSupported: true,
                };
            }
            if (!prev.jsonSupported) {
                return prev;
            }
            // Switching back to the visual builder drops invalid JSON edits and
            // keeps the last valid draft.
            return { ...prev, mode: 'visual', jsonError: null };
        });
    }, []);

    const onJsonChange = React.useCallback((text: string) => {
        setState((prev) => {
            const parsed = parseJsonRule(text);
            if (!parsed.ok) {
                return { ...prev, jsonText: text, jsonError: parsed.error };
            }
            if (!parsed.draft) {
                return { ...prev, jsonText: text, jsonError: null, jsonSupported: false };
            }
            return {
                ...prev,
                jsonText: text,
                jsonError: null,
                jsonSupported: true,
                draft: parsed.draft,
            };
        });
    }, []);

    const reset = React.useCallback((rule?: unknown) => {
        setState(initState(rule));
    }, []);

    const build = React.useCallback((): RuleBuildOutcome => {
        setState((prev) => (prev.attempted ? prev : { ...prev, attempted: true }));
        if (state.mode === 'json') {
            const parsed = parseJsonRule(state.jsonText);
            if (!parsed.ok) {
                return { ok: false, issues: [], jsonError: parsed.error };
            }
            if (!parsed.draft) {
                return { ok: true, rule: parsed.raw };
            }
            const outcome = buildRule(parsed.draft, retentionDays);
            return outcome.ok ? { ok: true, rule: parsed.raw } : outcome;
        }
        return buildRule(state.draft, retentionDays);
    }, [state.mode, state.jsonText, state.draft, retentionDays]);

    const issues = React.useMemo(
        () => (state.attempted ? validateDraft(state.draft, retentionDays) : []),
        [state.attempted, state.draft, retentionDays],
    );

    return {
        draft: state.draft,
        mode: state.mode,
        jsonText: state.jsonText,
        jsonError: state.jsonError,
        attempted: state.attempted,
        jsonSupported: state.jsonSupported,
        issues,
        setDraft,
        setMode,
        onJsonChange,
        reset,
        build,
    };
}
