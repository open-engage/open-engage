import * as React from 'react';

import { Plus, Trash2, X } from 'lucide-react';

import { Input } from '../ui/input';
import { Button } from '../ui/button';
import { selectClass } from '../forms';
import { cn } from '../../lib/utils';
import {
    ATTRIBUTE_OPERATORS,
    COMMON_ATTRIBUTES,
    COMMON_EVENTS,
    EVENT_OPERATORS,
    RULE_LIMITS,
    WINDOW_UNITS,
    addChild,
    draftStats,
    mapDraftNode,
    newAttribute,
    newEvent,
    newGroup,
    removeNode,
} from '../../lib/segmentRule/model';
import type {
    AttributeDraft,
    AttributeOp,
    AttributeValueType,
    DraftNode,
    EventDraft,
    GroupDraft,
    RuleIssue,
    RuleIssueField,
} from '../../lib/segmentRule/model';

const compactSelect = cn(selectClass, 'h-8 px-2 text-xs');

interface BuilderContext {
    root: GroupDraft;
    issues: RuleIssue[];
    disabled: boolean;
    stats: { nodes: number; attributes: number; events: number };
    attributeListId: string;
    eventListId: string;
    onChange: (next: GroupDraft) => void;
}

export interface RuleBuilderProps {
    root: GroupDraft;
    onChange: (next: GroupDraft) => void;
    issues?: RuleIssue[];
    disabled?: boolean;
}

function SegmentedToggle<T extends string>({
    label,
    value,
    options,
    onChange,
    disabled,
}: {
    label: string;
    value: T;
    options: ReadonlyArray<{ value: T; label: string }>;
    onChange: (next: T) => void;
    disabled?: boolean;
}) {
    return (
        <div
            role="group"
            aria-label={label}
            className="inline-flex rounded-md border border-input bg-background p-0.5 shadow-sm"
        >
            {options.map((option) => {
                const active = option.value === value;
                return (
                    <button
                        key={option.value}
                        type="button"
                        aria-pressed={active}
                        disabled={disabled}
                        onClick={() => onChange(option.value)}
                        className={cn(
                            'rounded px-2.5 py-0.5 text-xs font-medium transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring disabled:opacity-50',
                            active
                                ? 'bg-primary text-primary-foreground shadow-sm'
                                : 'text-muted-foreground hover:text-foreground',
                        )}
                    >
                        {option.label}
                    </button>
                );
            })}
        </div>
    );
}

function NegateButton({
    negated,
    onChange,
    disabled,
    label,
}: {
    negated: boolean;
    onChange: (next: boolean) => void;
    disabled?: boolean;
    label: string;
}) {
    return (
        <button
            type="button"
            aria-pressed={negated}
            aria-label={label}
            title={negated ? 'Remove NOT' : 'Add NOT (negate)'}
            disabled={disabled}
            onClick={() => onChange(!negated)}
            className={cn(
                'inline-flex h-6 items-center rounded border px-2 text-[10px] font-semibold uppercase tracking-wide transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring disabled:opacity-50',
                negated
                    ? 'border-destructive/50 bg-destructive/10 text-destructive'
                    : 'border-input bg-background text-muted-foreground hover:text-foreground',
            )}
        >
            NOT
        </button>
    );
}

function MiniField({
    label,
    htmlFor,
    className,
    children,
}: {
    label: string;
    htmlFor?: string;
    className?: string;
    children: React.ReactNode;
}) {
    return (
        <div className={cn('flex min-w-0 flex-col gap-1', className)}>
            <label htmlFor={htmlFor} className="text-[11px] font-medium uppercase tracking-wide text-muted-foreground">
                {label}
            </label>
            {children}
        </div>
    );
}

function IssueList({ issues }: { issues: RuleIssue[] }) {
    if (issues.length === 0) {
        return null;
    }
    return (
        <ul role="alert" className="mt-2 space-y-0.5 text-xs text-destructive">
            {issues.map((issue, index) => (
                <li key={`${issue.field}-${index}`}>{issue.message}</li>
            ))}
        </ul>
    );
}

function issuesFor(issues: RuleIssue[], nodeId: string): RuleIssue[] {
    return issues.filter((issue) => issue.nodeId === nodeId);
}

function hasIssue(issues: RuleIssue[], nodeId: string, field: RuleIssueField): boolean {
    return issues.some((issue) => issue.nodeId === nodeId && issue.field === field);
}

function PredicateHeader({
    kind,
    negated,
    onNegate,
    onRemove,
    disabled,
}: {
    kind: 'Attribute' | 'Event';
    negated: boolean;
    onNegate: (next: boolean) => void;
    onRemove: () => void;
    disabled?: boolean;
}) {
    return (
        <div className="flex items-center justify-between gap-2">
            <div className="flex items-center gap-2">
                <NegateButton
                    negated={negated}
                    onChange={onNegate}
                    disabled={disabled}
                    label={`Negate ${kind.toLowerCase()} condition`}
                />
                <span className="rounded bg-muted px-1.5 py-0.5 text-[10px] font-semibold uppercase tracking-wide text-muted-foreground">
                    {kind}
                </span>
            </div>
            <Button
                type="button"
                variant="ghost"
                size="icon"
                className="h-7 w-7 text-muted-foreground hover:text-destructive"
                aria-label={`Remove ${kind.toLowerCase()} condition`}
                disabled={disabled}
                onClick={onRemove}
            >
                <Trash2 className="h-3.5 w-3.5" aria-hidden="true" />
            </Button>
        </div>
    );
}

const VALUE_TYPE_OPTIONS: Array<{ value: AttributeValueType; label: string }> = [
    { value: 'string', label: 'Text' },
    { value: 'number', label: 'Number' },
    { value: 'boolean', label: 'Boolean' },
    { value: 'null', label: 'Null' },
];

function AttributeRow({ node, ctx }: { node: AttributeDraft; ctx: BuilderContext }) {
    const issues = issuesFor(ctx.issues, node.id);
    const operator = ATTRIBUTE_OPERATORS.find((entry) => entry.value === node.op);
    const operatorKind = operator?.valueKind ?? 'typed';
    const showType = operatorKind === 'typed' || operatorKind === 'list';

    const update = (patch: Partial<AttributeDraft>) => {
        ctx.onChange(
            mapDraftNode(ctx.root, node.id, (current) =>
                current.kind === 'attribute' ? { ...current, ...patch } : current,
            ),
        );
    };

    const changeOperator = (nextOp: AttributeOp) => {
        const nextKind = ATTRIBUTE_OPERATORS.find((entry) => entry.value === nextOp)?.valueKind ?? 'typed';
        if (nextKind === 'boolean') {
            update({ op: nextOp, valueType: 'boolean', value: node.value === 'false' ? 'false' : 'true' });
            return;
        }
        if (nextKind === 'number') {
            update({ op: nextOp, valueType: 'number', value: node.valueType === 'number' ? node.value : '' });
            return;
        }
        if (nextKind === 'text') {
            update({ op: nextOp, valueType: 'string' });
            return;
        }
        update({
            op: nextOp,
            valueType: node.valueType === 'null' && nextKind === 'list' ? 'string' : node.valueType,
        });
    };

    const valueInputClass = cn('h-8 text-xs', hasIssue(ctx.issues, node.id, 'value') && 'border-destructive');

    const renderValueControl = () => {
        if (operatorKind === 'typed' && node.valueType === 'null') {
            return (
                <div className="min-w-[9rem] flex-1">
                    <span className="mb-1 block text-[11px] font-medium uppercase tracking-wide text-muted-foreground">
                        Value
                    </span>
                    <p className="flex h-8 items-center text-xs text-muted-foreground">matches missing / null</p>
                </div>
            );
        }
        if (operatorKind === 'boolean') {
            return (
                <MiniField label="Value" htmlFor={`${node.id}-value`} className="w-36">
                    <select
                        id={`${node.id}-value`}
                        value={node.value === 'false' ? 'false' : 'true'}
                        onChange={(event) => update({ value: event.target.value })}
                        disabled={ctx.disabled}
                        className={compactSelect}
                    >
                        <option value="true">exists (present)</option>
                        <option value="false">does not exist (missing)</option>
                    </select>
                </MiniField>
            );
        }
        if (operatorKind === 'list') {
            const placeholder =
                node.valueType === 'number'
                    ? 'e.g. 1, 2, 3'
                    : node.valueType === 'boolean'
                      ? 'e.g. true, false'
                      : 'e.g. TR, US';
            return (
                <MiniField
                    label="Values (comma-separated)"
                    htmlFor={`${node.id}-value`}
                    className="min-w-[10rem] flex-1"
                >
                    <Input
                        id={`${node.id}-value`}
                        value={node.value}
                        onChange={(event) => update({ value: event.target.value })}
                        placeholder={placeholder}
                        disabled={ctx.disabled}
                        aria-invalid={hasIssue(ctx.issues, node.id, 'value') || undefined}
                        className={valueInputClass}
                    />
                </MiniField>
            );
        }
        if (operatorKind === 'typed' && node.valueType === 'boolean') {
            return (
                <MiniField label="Value" htmlFor={`${node.id}-value`} className="w-28">
                    <select
                        id={`${node.id}-value`}
                        value={node.value === 'false' ? 'false' : 'true'}
                        onChange={(event) => update({ value: event.target.value })}
                        disabled={ctx.disabled}
                        className={compactSelect}
                    >
                        <option value="true">true</option>
                        <option value="false">false</option>
                    </select>
                </MiniField>
            );
        }
        if (operatorKind === 'number' || (operatorKind === 'typed' && node.valueType === 'number')) {
            return (
                <MiniField label="Value" htmlFor={`${node.id}-value`} className="min-w-[9rem] flex-1">
                    <Input
                        id={`${node.id}-value`}
                        type="number"
                        step="any"
                        value={node.value}
                        onChange={(event) => update({ value: event.target.value })}
                        placeholder="e.g. 30"
                        disabled={ctx.disabled}
                        aria-invalid={hasIssue(ctx.issues, node.id, 'value') || undefined}
                        className={valueInputClass}
                    />
                </MiniField>
            );
        }
        return (
            <MiniField label="Value" htmlFor={`${node.id}-value`} className="min-w-[9rem] flex-1">
                <Input
                    id={`${node.id}-value`}
                    value={node.value}
                    onChange={(event) => update({ value: event.target.value })}
                    placeholder={operatorKind === 'text' ? 'e.g. newsletter' : 'e.g. TR'}
                    disabled={ctx.disabled}
                    maxLength={1024}
                    aria-invalid={hasIssue(ctx.issues, node.id, 'value') || undefined}
                    className={valueInputClass}
                />
            </MiniField>
        );
    };

    const typeOptions =
        operatorKind === 'list' ? VALUE_TYPE_OPTIONS.filter((option) => option.value !== 'null') : VALUE_TYPE_OPTIONS;

    return (
        <div className={cn('rounded-md border bg-background p-3', issues.length > 0 && 'border-destructive/60')}>
            <PredicateHeader
                kind="Attribute"
                negated={node.negated}
                onNegate={(next) => update({ negated: next })}
                onRemove={() => ctx.onChange(removeNode(ctx.root, node.id))}
                disabled={ctx.disabled}
            />
            <div className="mt-2.5 flex flex-wrap items-start gap-2">
                <MiniField label="Attribute" htmlFor={`${node.id}-attribute`} className="min-w-[9rem] flex-1">
                    <Input
                        id={`${node.id}-attribute`}
                        list={ctx.attributeListId}
                        value={node.attribute}
                        onChange={(event) => update({ attribute: event.target.value })}
                        placeholder="e.g. country"
                        maxLength={128}
                        disabled={ctx.disabled}
                        aria-invalid={hasIssue(ctx.issues, node.id, 'attribute') || undefined}
                        className={cn(
                            'h-8 font-mono text-xs',
                            hasIssue(ctx.issues, node.id, 'attribute') && 'border-destructive',
                        )}
                    />
                </MiniField>
                <MiniField label="Operator" htmlFor={`${node.id}-op`} className="w-44">
                    <select
                        id={`${node.id}-op`}
                        value={node.op}
                        onChange={(event) => changeOperator(event.target.value as AttributeOp)}
                        disabled={ctx.disabled}
                        className={compactSelect}
                    >
                        {ATTRIBUTE_OPERATORS.map((entry) => (
                            <option key={entry.value} value={entry.value}>
                                {entry.label}
                            </option>
                        ))}
                    </select>
                </MiniField>
                {showType ? (
                    <MiniField label="Type" htmlFor={`${node.id}-type`} className="w-24">
                        <select
                            id={`${node.id}-type`}
                            value={node.valueType}
                            onChange={(event) =>
                                update({
                                    valueType: event.target.value as AttributeValueType,
                                    value: event.target.value === 'null' ? '' : node.value,
                                })
                            }
                            disabled={ctx.disabled}
                            className={compactSelect}
                        >
                            {typeOptions.map((option) => (
                                <option key={option.value} value={option.value}>
                                    {option.label}
                                </option>
                            ))}
                        </select>
                    </MiniField>
                ) : null}
                {renderValueControl()}
            </div>
            <IssueList issues={issues} />
        </div>
    );
}

function EventRow({ node, ctx }: { node: EventDraft; ctx: BuilderContext }) {
    const issues = issuesFor(ctx.issues, node.id);
    const update = (patch: Partial<EventDraft>) => {
        ctx.onChange(
            mapDraftNode(ctx.root, node.id, (current) =>
                current.kind === 'event' ? { ...current, ...patch } : current,
            ),
        );
    };
    const countError = hasIssue(ctx.issues, node.id, 'count');
    const windowError = hasIssue(ctx.issues, node.id, 'window');
    const eventError = hasIssue(ctx.issues, node.id, 'event');

    return (
        <div className={cn('rounded-md border bg-background p-3', issues.length > 0 && 'border-destructive/60')}>
            <PredicateHeader
                kind="Event"
                negated={node.negated}
                onNegate={(next) => update({ negated: next })}
                onRemove={() => ctx.onChange(removeNode(ctx.root, node.id))}
                disabled={ctx.disabled}
            />
            <div className="mt-2.5 flex flex-wrap items-start gap-2">
                <MiniField label="Event" htmlFor={`${node.id}-event`} className="min-w-[10rem] flex-1">
                    <Input
                        id={`${node.id}-event`}
                        list={ctx.eventListId}
                        value={node.event}
                        onChange={(event) => update({ event: event.target.value })}
                        placeholder="e.g. order_completed"
                        maxLength={100}
                        disabled={ctx.disabled}
                        aria-invalid={eventError || undefined}
                        className={cn('h-8 font-mono text-xs', eventError && 'border-destructive')}
                    />
                </MiniField>
                <MiniField label="Occurs" htmlFor={`${node.id}-op`} className="w-28">
                    <select
                        id={`${node.id}-op`}
                        value={node.op}
                        onChange={(event) => update({ op: event.target.value === 'lte' ? 'lte' : 'gte' })}
                        disabled={ctx.disabled}
                        className={compactSelect}
                    >
                        {EVENT_OPERATORS.map((entry) => (
                            <option key={entry.value} value={entry.value}>
                                {entry.label}
                            </option>
                        ))}
                    </select>
                </MiniField>
                <MiniField label="Times" htmlFor={`${node.id}-count`} className="w-20">
                    <Input
                        id={`${node.id}-count`}
                        type="number"
                        min={0}
                        max={1000000}
                        step={1}
                        inputMode="numeric"
                        value={node.count}
                        onChange={(event) => update({ count: event.target.value })}
                        disabled={ctx.disabled}
                        aria-invalid={countError || undefined}
                        className={cn('h-8 text-xs', countError && 'border-destructive')}
                    />
                </MiniField>
                <MiniField label="In the last" htmlFor={`${node.id}-window-amount`} className="w-44">
                    <div className="flex gap-1">
                        <Input
                            id={`${node.id}-window-amount`}
                            type="number"
                            min={1}
                            step={1}
                            inputMode="numeric"
                            value={node.windowAmount}
                            onChange={(event) => update({ windowAmount: event.target.value })}
                            disabled={ctx.disabled}
                            aria-invalid={windowError || undefined}
                            className={cn('h-8 w-16 text-xs', windowError && 'border-destructive')}
                        />
                        <select
                            aria-label="Window unit"
                            value={node.windowUnit}
                            onChange={(event) => update({ windowUnit: event.target.value as EventDraft['windowUnit'] })}
                            disabled={ctx.disabled}
                            className={cn(compactSelect, 'flex-1')}
                        >
                            {WINDOW_UNITS.map((unit) => (
                                <option key={unit.value} value={unit.value}>
                                    {unit.plural}
                                </option>
                            ))}
                        </select>
                    </div>
                </MiniField>
            </div>
            <IssueList issues={issues} />
        </div>
    );
}

function GroupCard({
    group,
    depth,
    ctx,
    isRoot,
}: {
    group: GroupDraft;
    depth: number;
    ctx: BuilderContext;
    isRoot: boolean;
}) {
    const issues = issuesFor(ctx.issues, group.id);
    const atMaxChildren = group.children.length >= RULE_LIMITS.maxChildren;
    const atMaxNodes = ctx.stats.nodes >= RULE_LIMITS.maxNodes;
    const canAdd = !ctx.disabled && !atMaxChildren && !atMaxNodes;
    const canAddGroup = canAdd && depth < RULE_LIMITS.maxDepth;

    const update = (patch: Partial<GroupDraft>) => {
        ctx.onChange(
            mapDraftNode(ctx.root, group.id, (current) =>
                current.kind === 'group' ? { ...current, ...patch } : current,
            ),
        );
    };

    const append = (node: DraftNode) => {
        ctx.onChange(addChild(ctx.root, group.id, node));
    };

    const limitTitle = atMaxNodes
        ? `The rule already uses the maximum of ${RULE_LIMITS.maxNodes} nodes.`
        : atMaxChildren
          ? `A group can hold at most ${RULE_LIMITS.maxChildren} conditions.`
          : undefined;

    const renderChild = (child: DraftNode) => {
        if (child.kind === 'attribute') {
            return <AttributeRow key={child.id} node={child} ctx={ctx} />;
        }
        if (child.kind === 'event') {
            return <EventRow key={child.id} node={child} ctx={ctx} />;
        }
        return <GroupCard key={child.id} group={child} depth={depth + 1} ctx={ctx} isRoot={false} />;
    };

    return (
        <div
            role="group"
            aria-label={isRoot ? 'Segment rule' : 'Nested condition group'}
            className={cn(
                'rounded-lg border bg-card',
                isRoot ? 'p-3 sm:p-4' : 'border-l-2 border-l-primary/30 bg-muted/20 p-3',
                issues.some((issue) => issue.field === 'depth') && 'border-destructive/60',
            )}
        >
            <div className="flex flex-wrap items-center justify-between gap-2">
                <div className="flex flex-wrap items-center gap-2">
                    <span className="text-xs font-medium text-muted-foreground">Match</span>
                    <SegmentedToggle
                        label={isRoot ? 'Combine top-level conditions' : 'Combine nested conditions'}
                        value={group.combinator}
                        options={[
                            { value: 'and', label: 'All' },
                            { value: 'or', label: 'Any' },
                        ]}
                        onChange={(next) => update({ combinator: next })}
                        disabled={ctx.disabled}
                    />
                    <span className="text-xs text-muted-foreground">of the conditions below</span>
                </div>
                <div className="flex items-center gap-1">
                    <NegateButton
                        negated={group.negated}
                        onChange={(next) => update({ negated: next })}
                        disabled={ctx.disabled}
                        label={isRoot ? 'Negate rule group' : 'Negate nested group'}
                    />
                    {isRoot ? null : (
                        <Button
                            type="button"
                            variant="ghost"
                            size="icon"
                            className="h-7 w-7 text-muted-foreground hover:text-destructive"
                            aria-label="Remove group"
                            disabled={ctx.disabled}
                            onClick={() => ctx.onChange(removeNode(ctx.root, group.id))}
                        >
                            <X className="h-3.5 w-3.5" aria-hidden="true" />
                        </Button>
                    )}
                </div>
            </div>

            <div className="mt-3 space-y-2">
                {group.children.length === 0 ? (
                    <p className="rounded-md border border-dashed px-3 py-4 text-center text-xs text-muted-foreground">
                        No conditions yet. Add an attribute, event, or nested group.
                    </p>
                ) : (
                    group.children.map(renderChild)
                )}
            </div>

            <div className="mt-3 flex flex-wrap items-center gap-1.5">
                <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    className="h-7 px-2.5"
                    disabled={!canAdd}
                    title={limitTitle}
                    onClick={() => append(newAttribute())}
                >
                    <Plus className="h-3.5 w-3.5" aria-hidden="true" /> Attribute
                </Button>
                <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    className="h-7 px-2.5"
                    disabled={!canAdd}
                    title={limitTitle}
                    onClick={() => append(newEvent())}
                >
                    <Plus className="h-3.5 w-3.5" aria-hidden="true" /> Event
                </Button>
                <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    className="h-7 px-2.5"
                    disabled={!canAddGroup}
                    title={
                        depth >= RULE_LIMITS.maxDepth ? `Maximum nesting depth is ${RULE_LIMITS.maxDepth}.` : limitTitle
                    }
                    onClick={() => append(newGroup())}
                >
                    <Plus className="h-3.5 w-3.5" aria-hidden="true" /> Group
                </Button>
            </div>

            <IssueList issues={issues} />
        </div>
    );
}

/** Visual query builder for Segment Rule IR v1. */
export function RuleBuilder({ root, onChange, issues = [], disabled = false }: RuleBuilderProps) {
    const listId = React.useId();
    const attributeListId = `${listId}-attributes`;
    const eventListId = `${listId}-events`;
    const stats = React.useMemo(() => draftStats(root), [root]);
    const ctx: BuilderContext = {
        root,
        issues,
        disabled,
        stats,
        attributeListId,
        eventListId,
        onChange,
    };

    return (
        <div className="space-y-2">
            <datalist id={attributeListId}>
                {COMMON_ATTRIBUTES.map((attribute) => (
                    <option key={attribute} value={attribute} />
                ))}
            </datalist>
            <datalist id={eventListId}>
                {COMMON_EVENTS.map((event) => (
                    <option key={event} value={event} />
                ))}
            </datalist>
            <GroupCard group={root} depth={1} ctx={ctx} isRoot />
            <p className="text-[11px] text-muted-foreground">
                {stats.nodes} of {RULE_LIMITS.maxNodes} nodes · {stats.attributes} of{' '}
                {RULE_LIMITS.maxAttributePredicates} attribute conditions · {stats.events} of{' '}
                {RULE_LIMITS.maxEventPredicates} event conditions
            </p>
        </div>
    );
}
