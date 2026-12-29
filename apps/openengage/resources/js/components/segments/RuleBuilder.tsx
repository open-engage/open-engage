import * as React from 'react';

import { PlusIcon, TrashIcon, XIcon } from '@phosphor-icons/react';

import { Input } from '../ui/input';
import { Button } from '../ui/button';
import { Label } from '../ui/label';
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '../ui/select';
import { Toggle } from '../ui/toggle';
import { ToggleGroup, ToggleGroupItem } from '../ui/toggle-group';
import { cn } from '../../lib/utils';
import {
    ATTRIBUTE_OPERATORS,
    COMMON_ATTRIBUTES,
    COMMON_EVENTS,
    CONSENT_CHANNELS,
    CONSENT_STATUSES,
    EVENT_FILTER_OPERATORS,
    EVENT_FILTER_VALUE_TYPES,
    EVENT_OPERATORS,
    RULE_LIMITS,
    WINDOW_UNITS,
    addChild,
    draftStats,
    mapDraftNode,
    newAttribute,
    newConsent,
    newEvent,
    newEventFilter,
    newGroup,
    removeNode,
} from '../../lib/segmentRule/model';
import type {
    AttributeDraft,
    AttributeOp,
    AttributeValueType,
    ConsentChannel,
    ConsentDraft,
    ConsentStatus,
    DraftNode,
    EventDraft,
    EventFilterDraft,
    EventFilterOp,
    EventFilterValueType,
    GroupDraft,
    RuleIssue,
    RuleIssueField,
    SegmentCatalog,
} from '../../lib/segmentRule/model';
import {
    appendToSection,
    canAddChildAtDepth,
    detectSections,
    nodeDepth,
    normalizeSections,
    setSectionCombinator,
    setTopCombinator,
} from '../../lib/segmentRule/sections';
import type { Combinator } from '../../lib/segmentRule/sections';

interface BuilderContext {
    root: GroupDraft;
    issues: RuleIssue[];
    disabled: boolean;
    stats: { nodes: number; attributes: number; events: number };
    attributeListId: string;
    eventListId: string;
    catalog: SegmentCatalog | null;
    retentionDays?: number;
    onChange: (next: GroupDraft) => void;
}

export interface RuleBuilderProps {
    root: GroupDraft;
    onChange: (next: GroupDraft) => void;
    issues?: RuleIssue[];
    disabled?: boolean;
    catalog?: SegmentCatalog | null;
    retentionDays?: number;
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
        <ToggleGroup
            aria-label={label}
            value={[value]}
            onValueChange={(next) => {
                const selected = next[0];
                if (selected) {
                    onChange(selected as T);
                }
            }}
            disabled={disabled}
            variant="outline"
            size="sm"
            spacing={0}
        >
            {options.map((option) => (
                <ToggleGroupItem key={option.value} value={option.value}>
                    {option.label}
                </ToggleGroupItem>
            ))}
        </ToggleGroup>
    );
}

function CombinationSelect({
    label,
    value,
    onChange,
    disabled,
    toneClass = 'bg-primary-tint text-on-primary-tint',
}: {
    label: string;
    value: Combinator;
    onChange: (value: Combinator) => void;
    disabled?: boolean;
    toneClass?: string;
}) {
    return (
        <Select value={value} disabled={disabled} onValueChange={(value) => onChange(value === 'or' ? 'or' : 'and')}
            items={{
                "and": "MATCH ALL (AND)",
                "or": "MATCH ANY (OR)",
            }}>
            <SelectTrigger className={cn(
                'rule-combination h-7 border-none bg-transparent py-0 pr-2 pl-2 text-xs font-medium focus-visible:ring-2 focus-visible:ring-ring',
                toneClass,
            )} aria-label={label}>
                <SelectValue />
            </SelectTrigger>
            <SelectContent>
                <SelectItem value="and">MATCH ALL (AND)</SelectItem>
                <SelectItem value="or">MATCH ANY (OR)</SelectItem>
            </SelectContent>
        </Select>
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
        <Toggle
            pressed={negated}
            onPressedChange={onChange}
            disabled={disabled}
            aria-label={label}
            title={negated ? 'Remove NOT' : 'Add NOT (negate)'}
            variant="outline"
            size="sm"
            className={cn('h-7 min-w-0 shrink-0 px-2 text-[10px]', negated && 'border-destructive/50 text-destructive')}
        >
            NOT
        </Toggle>
    );
}

/** Visible label on narrow screens; screen-reader label on one-line desktop rows. */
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
            <Label htmlFor={htmlFor} className="text-[11px] tracking-wide sm:sr-only">
                {label}
            </Label>
            {children}
        </div>
    );
}

function IssueList({ issues, id }: { issues: RuleIssue[]; id?: string }) {
    if (issues.length === 0) {
        return null;
    }
    return (
        <ul id={id} role="alert" className="mt-1.5 flex flex-col gap-0.5 text-xs text-on-destructive-tint">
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

function removeFromDraft(ctx: BuilderContext, nodeId: string) {
    ctx.onChange(normalizeSections(removeNode(ctx.root, nodeId)));
}

/** One compact predicate row: controls on a single line, issues beneath. */
function RowShell({
    kind,
    negated,
    onNegate,
    onRemove,
    disabled,
    issues,
    nodeId,
    children,
}: {
    kind: 'attribute' | 'event' | 'consent';
    negated: boolean;
    onNegate: (next: boolean) => void;
    onRemove: () => void;
    disabled?: boolean;
    issues: RuleIssue[];
    nodeId: string;
    children: React.ReactNode;
}) {
    const kindLabel = kind === 'attribute' ? 'Attribute' : kind === 'event' ? 'Event' : 'Consent';
    return (
        <div
            className={cn('border bg-surface p-2', issues.length > 0 && 'border-destructive/60 bg-destructive-tint/20')}
        >
            <div className="flex flex-wrap items-end gap-2">
                <NegateButton
                    negated={negated}
                    onChange={onNegate}
                    disabled={disabled}
                    label={`Negate ${kindLabel.toLowerCase()} condition`}
                />
                {children}
                <Button
                    type="button"
                    variant="ghost"
                    size="icon-xs"
                    className="shrink-0 text-muted-foreground hover:text-destructive"
                    aria-label={`Remove ${kindLabel.toLowerCase()} condition`}
                    disabled={disabled}
                    onClick={onRemove}
                >
                    <TrashIcon aria-hidden="true" />
                </Button>
            </div>
            <IssueList id={`${nodeId}-issues`} issues={issues} />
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

    const describedBy = issues.length > 0 ? `${node.id}-issues` : undefined;
    const invalid = (field: RuleIssueField) => hasIssue(ctx.issues, node.id, field) || undefined;

    const renderValueControl = () => {
        if (operatorKind === 'typed' && node.valueType === 'null') {
            return (
                <div className="min-w-36 flex-1">
                    <span className="mb-1 block text-[11px] font-medium tracking-wide text-muted-foreground sm:sr-only">
                        Value
                    </span>
                    <p className="flex h-8 items-center text-[13px] text-muted-foreground">matches missing / null</p>
                </div>
            );
        }
        if (operatorKind === 'boolean') {
            return (
                <MiniField label="Value" htmlFor={`${node.id}-value`} className="w-44">
                    <Select id={`${node.id}-value`} value={node.value === 'false' ? 'false' : 'true'} onValueChange={(value) => update({ value: value ?? '' })} disabled={ctx.disabled}
                        items={{
                            "true": "exists (present)",
                            "false": "does not exist (missing)",
                        }}>
                        <SelectTrigger className="w-full">
                            <SelectValue />
                        </SelectTrigger>
                        <SelectContent>
                            <SelectItem value="true">exists (present)</SelectItem>
                            <SelectItem value="false">does not exist (missing)</SelectItem>
                        </SelectContent>
                    </Select>
                </MiniField>
            );
        }
        if (operatorKind === 'list') {
            const placeholder =
                node.valueType === 'number'
                    ? 'e.g. 1, 2, 3'
                    : node.valueType === 'boolean'
                      ? 'e.g. true, false'
                      : 'e.g. FR, DE, NL';
            return (
                <MiniField label="Values (comma-separated)" htmlFor={`${node.id}-value`} className="min-w-36 flex-1">
                    <Input
                        id={`${node.id}-value`}
                        value={node.value}
                        onChange={(event) => update({ value: event.target.value })}
                        placeholder={placeholder}
                        disabled={ctx.disabled}
                        aria-invalid={invalid('value')}
                        aria-describedby={describedBy}
                    />
                </MiniField>
            );
        }
        if (operatorKind === 'typed' && node.valueType === 'boolean') {
            return (
                <MiniField label="Value" htmlFor={`${node.id}-value`} className="w-28">
                    <Select id={`${node.id}-value`} value={node.value === 'false' ? 'false' : 'true'} onValueChange={(value) => update({ value: value ?? '' })} disabled={ctx.disabled}>
                        <SelectTrigger className="w-full">
                            <SelectValue />
                        </SelectTrigger>
                        <SelectContent>
                            <SelectItem value="true">true</SelectItem>
                            <SelectItem value="false">false</SelectItem>
                        </SelectContent>
                    </Select>
                </MiniField>
            );
        }
        if (operatorKind === 'number' || (operatorKind === 'typed' && node.valueType === 'number')) {
            return (
                <MiniField label="Value" htmlFor={`${node.id}-value`} className="min-w-36 flex-1">
                    <Input
                        id={`${node.id}-value`}
                        type="number"
                        step="any"
                        value={node.value}
                        onChange={(event) => update({ value: event.target.value })}
                        placeholder="e.g. 30"
                        disabled={ctx.disabled}
                        aria-invalid={invalid('value')}
                        aria-describedby={describedBy}
                    />
                </MiniField>
            );
        }
        return (
            <MiniField label="Value" htmlFor={`${node.id}-value`} className="min-w-36 flex-1">
                <Input
                    id={`${node.id}-value`}
                    value={node.value}
                    onChange={(event) => update({ value: event.target.value })}
                    placeholder={operatorKind === 'text' ? 'e.g. newsletter' : 'e.g. Enterprise'}
                    disabled={ctx.disabled}
                    maxLength={1024}
                    aria-invalid={invalid('value')}
                    aria-describedby={describedBy}
                />
            </MiniField>
        );
    };

    const typeOptions =
        operatorKind === 'list' ? VALUE_TYPE_OPTIONS.filter((option) => option.value !== 'null') : VALUE_TYPE_OPTIONS;

    return (
        <RowShell
            kind="attribute"
            nodeId={node.id}
            negated={node.negated}
            onNegate={(next) => update({ negated: next })}
            onRemove={() => removeFromDraft(ctx, node.id)}
            disabled={ctx.disabled}
            issues={issues}
        >
            <MiniField label="Attribute" htmlFor={`${node.id}-attribute`} className="min-w-36 flex-1">
                <Input
                    id={`${node.id}-attribute`}
                    list={ctx.attributeListId}
                    value={node.attribute}
                    onChange={(event) => update({ attribute: event.target.value })}
                    placeholder="Attribute: plan"
                    maxLength={128}
                    disabled={ctx.disabled}
                    aria-invalid={invalid('attribute')}
                    aria-describedby={describedBy}
                    className="font-mono text-xs"
                />
            </MiniField>
            <MiniField label="Operator" htmlFor={`${node.id}-op`} className="w-40">
                <Select id={`${node.id}-op`} value={node.op} onValueChange={(value) => changeOperator(value as AttributeOp)} disabled={ctx.disabled}
                    items={Object.fromEntries(ATTRIBUTE_OPERATORS.map((entry) => [entry.value, entry.label]))}>
                    <SelectTrigger className="w-full">
                        <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                        {ATTRIBUTE_OPERATORS.map((entry) => (
                            <SelectItem key={entry.value} value={entry.value}>
                                {entry.label}
                            </SelectItem>
                        ))}
                    </SelectContent>
                </Select>
            </MiniField>
            {showType ? (
                <MiniField label="Type" htmlFor={`${node.id}-type`} className="w-28">
                    <Select id={`${node.id}-type`} value={node.valueType} onValueChange={(value) =>
                            update({
                                valueType: value as AttributeValueType,
                                value: value === 'null' ? '' : node.value,
                            })
                        } disabled={ctx.disabled}
                        items={Object.fromEntries(typeOptions.map((option) => [option.value, option.label]))}>
                        <SelectTrigger className="w-full">
                            <SelectValue />
                        </SelectTrigger>
                        <SelectContent>
                            {typeOptions.map((option) => (
                                <SelectItem key={option.value} value={option.value}>
                                    {option.label}
                                </SelectItem>
                            ))}
                        </SelectContent>
                    </Select>
                </MiniField>
            ) : null}
            {renderValueControl()}
        </RowShell>
    );
}

function EventFilterRow({
    filter,
    index,
    propertyListId,
    describedBy,
    filterInvalid,
    disabled,
    onUpdate,
    onRemove,
}: {
    filter: EventFilterDraft;
    index: number;
    propertyListId: string;
    describedBy?: string;
    filterInvalid?: boolean;
    disabled: boolean;
    onUpdate: (patch: Partial<EventFilterDraft>) => void;
    onRemove: () => void;
}) {
    const operator = EVENT_FILTER_OPERATORS.find((entry) => entry.value === filter.op);
    const operatorKind = operator?.valueKind ?? 'typed';
    const changeOperator = (nextOp: EventFilterOp) => {
        const nextKind = EVENT_FILTER_OPERATORS.find((entry) => entry.value === nextOp)?.valueKind ?? 'typed';
        if (nextKind === 'boolean') {
            onUpdate({ op: nextOp, valueType: 'boolean', value: filter.value === 'false' ? 'false' : 'true' });
            return;
        }
        if (nextKind === 'number') {
            onUpdate({ op: nextOp, valueType: 'number', value: filter.valueType === 'number' ? filter.value : '' });
            return;
        }
        onUpdate({ op: nextOp });
    };
    const valueControl = () => {
        if (operatorKind === 'boolean' || (operatorKind === 'typed' && filter.valueType === 'boolean')) {
            return (
                <MiniField label="Value" htmlFor={`${filter.id}-value`} className="w-36">
                    <Select
                        id={`${filter.id}-value`}
                        value={filter.value === 'false' ? 'false' : 'true'}
                        onValueChange={(value) => onUpdate({ value: value ?? '' })}
                        disabled={disabled}
                        items={
                            operatorKind === 'boolean'
                                ? { true: 'exists (present)', false: 'does not exist (missing)' }
                                : { true: 'true', false: 'false' }
                        }
                    >
                        <SelectTrigger className="w-full" aria-label={`Filter ${index + 1} value`}>
                            <SelectValue />
                        </SelectTrigger>
                        <SelectContent>
                            {operatorKind === 'boolean' ? (
                                <>
                                    <SelectItem value="true">exists (present)</SelectItem>
                                    <SelectItem value="false">does not exist (missing)</SelectItem>
                                </>
                            ) : (
                                <>
                                    <SelectItem value="true">true</SelectItem>
                                    <SelectItem value="false">false</SelectItem>
                                </>
                            )}
                        </SelectContent>
                    </Select>
                </MiniField>
            );
        }
        if (operatorKind === 'number' || (operatorKind === 'typed' && filter.valueType === 'number')) {
            return (
                <MiniField label="Value" htmlFor={`${filter.id}-value`} className="min-w-28 flex-1">
                    <Input
                        id={`${filter.id}-value`}
                        type="number"
                        step="any"
                        value={filter.value}
                        onChange={(event) => onUpdate({ value: event.target.value })}
                        placeholder="e.g. 100"
                        disabled={disabled}
                        aria-label={`Filter ${index + 1} value`}
                        aria-invalid={filterInvalid}
                        aria-describedby={describedBy}
                    />
                </MiniField>
            );
        }
        return (
            <MiniField label="Value" htmlFor={`${filter.id}-value`} className="min-w-28 flex-1">
                <Input
                    id={`${filter.id}-value`}
                    value={filter.value}
                    onChange={(event) => onUpdate({ value: event.target.value })}
                    placeholder="e.g. USD"
                    maxLength={1024}
                    disabled={disabled}
                    aria-label={`Filter ${index + 1} value`}
                    aria-invalid={filterInvalid}
                    aria-describedby={describedBy}
                />
            </MiniField>
        );
    };
    return (
        <li className="flex flex-wrap items-end gap-2">
            <MiniField label="Property" htmlFor={`${filter.id}-property`} className="min-w-32 flex-1">
                <Input
                    id={`${filter.id}-property`}
                    list={propertyListId}
                    value={filter.property}
                    onChange={(event) => onUpdate({ property: event.target.value })}
                    placeholder="Property: currency"
                    maxLength={128}
                    disabled={disabled}
                    aria-label={`Filter ${index + 1} property`}
                    aria-invalid={filterInvalid}
                    aria-describedby={describedBy}
                    className="font-mono text-xs"
                />
            </MiniField>
            <MiniField label="Operator" htmlFor={`${filter.id}-op`} className="w-36">
                <Select
                    id={`${filter.id}-op`}
                    value={filter.op}
                    onValueChange={(value) => changeOperator(value as EventFilterOp)}
                    disabled={disabled}
                    items={Object.fromEntries(EVENT_FILTER_OPERATORS.map((entry) => [entry.value, entry.label]))}
                >
                    <SelectTrigger className="w-full" aria-label={`Filter ${index + 1} operator`}>
                        <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                        {EVENT_FILTER_OPERATORS.map((entry) => (
                            <SelectItem key={entry.value} value={entry.value}>
                                {entry.label}
                            </SelectItem>
                        ))}
                    </SelectContent>
                </Select>
            </MiniField>
            {operatorKind === 'typed' ? (
                <MiniField label="Type" htmlFor={`${filter.id}-type`} className="w-24">
                    <Select
                        id={`${filter.id}-type`}
                        value={filter.valueType}
                        onValueChange={(value) => onUpdate({ valueType: value as EventFilterValueType })}
                        disabled={disabled}
                        items={Object.fromEntries(EVENT_FILTER_VALUE_TYPES.map((option) => [option.value, option.label]))}
                    >
                        <SelectTrigger className="w-full" aria-label={`Filter ${index + 1} value type`}>
                            <SelectValue />
                        </SelectTrigger>
                        <SelectContent>
                            {EVENT_FILTER_VALUE_TYPES.map((option) => (
                                <SelectItem key={option.value} value={option.value}>
                                    {option.label}
                                </SelectItem>
                            ))}
                        </SelectContent>
                    </Select>
                </MiniField>
            ) : null}
            {valueControl()}
            <Button
                type="button"
                variant="ghost"
                size="icon-xs"
                className="shrink-0 text-muted-foreground hover:text-destructive"
                aria-label={`Remove filter ${index + 1}`}
                disabled={disabled}
                onClick={onRemove}
            >
                <TrashIcon aria-hidden="true" />
            </Button>
        </li>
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
    const describedBy = issues.length > 0 ? `${node.id}-issues` : undefined;
    const invalid = (field: RuleIssueField) => hasIssue(ctx.issues, node.id, field) || undefined;
    const propertyListId = `${node.id}-filter-properties`;
    const observed = ctx.catalog?.properties[node.event.trim()];
    const eventProperties = Array.isArray(observed) ? observed : [];
    const atFilterLimit = node.filters.length >= RULE_LIMITS.maxEventFilters;
    const updateFilter = (filterId: string, patch: Partial<EventFilterDraft>) =>
        update({
            filters: node.filters.map((filter) => (filter.id === filterId ? { ...filter, ...patch } : filter)),
        });

    return (
      <div className="flex min-w-0 flex-col gap-2">
        <RowShell
            kind="event"
            nodeId={node.id}
            negated={node.negated}
            onNegate={(next) => update({ negated: next })}
            onRemove={() => removeFromDraft(ctx, node.id)}
            disabled={ctx.disabled}
            issues={issues}
        >
            <MiniField label="Event" htmlFor={`${node.id}-event`} className="min-w-40 flex-1">
                <Input
                    id={`${node.id}-event`}
                    list={ctx.eventListId}
                    value={node.event}
                    onChange={(event) => update({ event: event.target.value })}
                    placeholder="Event: order_completed"
                    maxLength={100}
                    disabled={ctx.disabled}
                    aria-invalid={invalid('event')}
                    aria-describedby={describedBy}
                    className="font-mono text-xs"
                />
            </MiniField>
            <MiniField label="Aggregation" htmlFor={`${node.id}-op`} className="w-32">
                <Select id={`${node.id}-op`} value={node.op} onValueChange={(value) =>
                        update({
                            op: value === 'lte' ? 'lte' : value === 'eq' ? 'eq' : 'gte',
                        })
                    } disabled={ctx.disabled}
                    items={Object.fromEntries(EVENT_OPERATORS.map((entry) => [entry.value, entry.label]))}>
                    <SelectTrigger className="w-full">
                        <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                        {EVENT_OPERATORS.map((entry) => (
                            <SelectItem key={entry.value} value={entry.value}>
                                {entry.label}
                            </SelectItem>
                        ))}
                    </SelectContent>
                </Select>
            </MiniField>
            <MiniField label="Count" htmlFor={`${node.id}-count`} className="w-20">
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
                    aria-invalid={invalid('count')}
                    aria-describedby={describedBy}
                    className="tabular-nums"
                />
            </MiniField>
            <span
                className="hidden pb-1 text-[12px] whitespace-nowrap text-muted-foreground sm:block"
                aria-hidden="true"
            >
                times in last
            </span>
            <MiniField label="Window" htmlFor={`${node.id}-window-amount`} className="w-44">
                <div className="flex gap-1.5">
                    <Input
                        id={`${node.id}-window-amount`}
                        type="number"
                        min={1}
                        step={1}
                        inputMode="numeric"
                        value={node.windowAmount}
                        onChange={(event) => update({ windowAmount: event.target.value })}
                        disabled={ctx.disabled}
                        aria-invalid={invalid('window')}
                        aria-describedby={describedBy}
                        className="w-16 tabular-nums"
                    />
                    <Select value={node.windowUnit} onValueChange={(value) => update({ windowUnit: value as EventDraft['windowUnit'] })} disabled={ctx.disabled}
                        items={Object.fromEntries(WINDOW_UNITS.map((unit) => [unit.value, unit.plural]))}>
                        <SelectTrigger aria-label="Window unit" className="min-w-0 flex-1">
                            <SelectValue />
                        </SelectTrigger>
                        <SelectContent>
                            {WINDOW_UNITS.map((unit) => (
                                <SelectItem key={unit.value} value={unit.value}>
                                    {unit.plural}
                                </SelectItem>
                            ))}
                        </SelectContent>
                    </Select>
                </div>
            </MiniField>
        </RowShell>
        <div className="border bg-surface/60 p-2" aria-label={`Property filters for ${node.event.trim() || 'event'}`}>
            <div className="flex flex-wrap items-center justify-between gap-2">
                <p className="text-[11px] font-semibold tracking-wide text-muted-foreground uppercase">
                    Filter properties
                </p>
                <Button
                    type="button"
                    variant="outline"
                    size="xs"
                    disabled={ctx.disabled || atFilterLimit}
                    title={atFilterLimit ? `At most ${RULE_LIMITS.maxEventFilters} filters per event.` : undefined}
                    onClick={() => update({ filters: [...node.filters, newEventFilter()] })}
                >
                    <PlusIcon data-icon="inline-start" aria-hidden="true" /> Add filter
                </Button>
            </div>
            <p className="mt-1 text-[11px] text-muted-foreground">
                Every filter must match on the same occurrence. Only occurrences passing all filters are counted.
            </p>
            {ctx.catalog ? (
                <p className="mt-0.5 text-[11px] text-muted-foreground">
                    Property suggestions are sampled from retained events and may not be exhaustive; type any
                    property name.
                </p>
            ) : null}
            <datalist id={propertyListId}>
                {eventProperties.map((property) => (
                    <option key={property} value={property} />
                ))}
            </datalist>
            {node.filters.length === 0 ? (
                <p className="mt-2 text-[11px] text-muted-foreground">No property filters — every occurrence counts.</p>
            ) : (
                <ul className="mt-2 flex flex-col gap-2">
                    {node.filters.map((filter, index) => (
                        <EventFilterRow
                            key={filter.id}
                            filter={filter}
                            index={index}
                            propertyListId={propertyListId}
                            describedBy={describedBy}
                            filterInvalid={invalid('filters')}
                            disabled={ctx.disabled}
                            onUpdate={(patch) => updateFilter(filter.id, patch)}
                            onRemove={() =>
                                update({ filters: node.filters.filter((entry) => entry.id !== filter.id) })
                            }
                        />
                    ))}
                </ul>
            )}
        </div>
      </div>
    );
}

function ConsentRow({ node, ctx }: { node: ConsentDraft; ctx: BuilderContext }) {
    const issues = issuesFor(ctx.issues, node.id);
    const update = (patch: Partial<ConsentDraft>) => {
        ctx.onChange(
            mapDraftNode(ctx.root, node.id, (current) =>
                current.kind === 'consent' ? { ...current, ...patch } : current,
            ),
        );
    };
    const describedBy = issues.length > 0 ? `${node.id}-issues` : undefined;
    const invalid = (field: RuleIssueField) => hasIssue(ctx.issues, node.id, field) || undefined;

    return (
        <RowShell
            kind="consent"
            nodeId={node.id}
            negated={node.negated}
            onNegate={(next) => update({ negated: next })}
            onRemove={() => removeFromDraft(ctx, node.id)}
            disabled={ctx.disabled}
            issues={issues}
        >
            <MiniField label="Channel" htmlFor={`${node.id}-channel`} className="w-36">
                <Select id={`${node.id}-channel`} value={node.channel} onValueChange={(value) => update({ channel: value as ConsentChannel })} disabled={ctx.disabled}
                    items={Object.fromEntries(CONSENT_CHANNELS.map((entry) => [entry.value, entry.label]))}>
                    <SelectTrigger aria-invalid={invalid('channel')} aria-describedby={describedBy} className="w-full">
                        <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                        {CONSENT_CHANNELS.map((entry) => (
                            <SelectItem key={entry.value} value={entry.value}>
                                {entry.label}
                            </SelectItem>
                        ))}
                    </SelectContent>
                </Select>
            </MiniField>
            <MiniField label="Purpose" htmlFor={`${node.id}-purpose`} className="min-w-36 flex-1">
                <Input
                    id={`${node.id}-purpose`}
                    value={node.purpose}
                    onChange={(event) => update({ purpose: event.target.value })}
                    placeholder="e.g. marketing"
                    maxLength={100}
                    disabled={ctx.disabled}
                    aria-invalid={invalid('purpose')}
                    aria-describedby={describedBy}
                    className="font-mono text-xs"
                />
            </MiniField>
            <MiniField label="Effective state" htmlFor={`${node.id}-status`} className="w-36">
                <Select id={`${node.id}-status`} value={node.status} onValueChange={(value) => update({ status: value as ConsentStatus })} disabled={ctx.disabled}
                    items={Object.fromEntries(CONSENT_STATUSES.map((entry) => [entry.value, entry.label]))}>
                    <SelectTrigger aria-invalid={invalid('status')} aria-describedby={describedBy} className="w-full">
                        <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                        {CONSENT_STATUSES.map((entry) => (
                            <SelectItem key={entry.value} value={entry.value}>
                                {entry.label}
                            </SelectItem>
                        ))}
                    </SelectContent>
                </Select>
            </MiniField>
        </RowShell>
    );
}

function NodeRow({ node, ctx, depth }: { node: DraftNode; ctx: BuilderContext; depth: number }) {
    if (node.kind === 'attribute') {
        return <AttributeRow node={node} ctx={ctx} />;
    }
    if (node.kind === 'event') {
        return <EventRow node={node} ctx={ctx} />;
    }
    if (node.kind === 'consent') {
        return <ConsentRow node={node} ctx={ctx} />;
    }
    return <NestedGroupCard group={node} ctx={ctx} depth={depth} />;
}

function limitTitleFor(ctx: BuilderContext, targetChildren: number): string | undefined {
    if (ctx.stats.nodes >= RULE_LIMITS.maxNodes) {
        return `The rule already uses the maximum of ${RULE_LIMITS.maxNodes} nodes.`;
    }
    if (targetChildren >= RULE_LIMITS.maxChildren) {
        return `A group can hold at most ${RULE_LIMITS.maxChildren} conditions.`;
    }
    return undefined;
}

function AddButtons({
    ctx,
    targetGroupId,
    targetChildren,
    depth,
    kinds,
}: {
    ctx: BuilderContext;
    targetGroupId: string;
    targetChildren: number;
    depth: number;
    kinds: ReadonlyArray<'attribute' | 'event' | 'consent' | 'group'>;
}) {
    const atMaxNodes = ctx.stats.nodes >= RULE_LIMITS.maxNodes;
    const canAdd = !ctx.disabled && !atMaxNodes && targetChildren < RULE_LIMITS.maxChildren;
    const title = limitTitleFor(ctx, targetChildren);
    const append = (node: DraftNode) => ctx.onChange(addChild(ctx.root, targetGroupId, node));
    const factories: Record<string, { label: string; make: () => DraftNode }> = {
        attribute: { label: 'Add Rule', make: () => newAttribute() },
        event: { label: 'Add Event Rule', make: () => newEvent() },
        consent: { label: 'Consent', make: () => newConsent() },
        group: { label: 'Group', make: () => newGroup() },
    };
    return (
        <div className="flex flex-wrap items-center gap-1.5">
            {kinds.map((kind) => {
                const isGroup = kind === 'group';
                const depthBlocked = !canAddChildAtDepth(depth, isGroup ? 'group' : 'leaf');
                return (
                    <Button
                        key={kind}
                        type="button"
                        variant="outline"
                        size="xs"
                        disabled={!canAdd || depthBlocked}
                        title={
                            depthBlocked
                                ? isGroup
                                    ? `Maximum nesting depth is ${RULE_LIMITS.maxDepth}: a new group here would leave no room for its conditions.`
                                    : `Maximum nesting depth is ${RULE_LIMITS.maxDepth}: this condition would exceed it.`
                                : title
                        }
                        onClick={() => append(factories[kind].make())}
                    >
                        <PlusIcon data-icon="inline-start" aria-hidden="true" />
                        {factories[kind].label}
                    </Button>
                );
            })}
        </div>
    );
}

/** Recursive nested group with its own independent All/Any combinator. */
function NestedGroupCard({ group, ctx, depth }: { group: GroupDraft; ctx: BuilderContext; depth: number }) {
    const issues = issuesFor(ctx.issues, group.id);
    const depthIssue = issues.some((issue) => issue.field === 'depth');
    const update = (patch: Partial<GroupDraft>) => {
        ctx.onChange(
            mapDraftNode(ctx.root, group.id, (current) =>
                current.kind === 'group' ? { ...current, ...patch } : current,
            ),
        );
    };
    return (
        <div
            role="group"
            aria-label="Nested condition group"
            className={cn('border border-l-2 border-l-primary/40 bg-card p-3', depthIssue && 'border-destructive/60')}
        >
            <div className="flex flex-wrap items-center justify-between gap-2">
                <div className="flex flex-wrap items-center gap-2">
                    <span className="text-[11px] font-semibold tracking-wide text-muted-foreground uppercase">
                        Match
                    </span>
                    <SegmentedToggle
                        label="Combine nested conditions"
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
                        label="Negate nested group"
                    />
                    <Button
                        type="button"
                        variant="ghost"
                        size="icon-xs"
                        className="text-muted-foreground hover:text-destructive"
                        aria-label="Remove group"
                        disabled={ctx.disabled}
                        onClick={() => removeFromDraft(ctx, group.id)}
                    >
                        <XIcon aria-hidden="true" />
                    </Button>
                </div>
            </div>
            <div className="mt-2 flex flex-col gap-2">
                {group.children.length === 0 ? (
                    <p className="border border-dashed px-3 py-3 text-center text-xs text-muted-foreground">
                        No conditions yet. Add an attribute, event, or nested group.
                    </p>
                ) : (
                    group.children.map((child) => <NodeRow key={child.id} node={child} ctx={ctx} depth={depth + 1} />)
                )}
            </div>
            <div className="mt-2">
                <AddButtons
                    ctx={ctx}
                    targetGroupId={group.id}
                    targetChildren={group.children.length}
                    depth={depth}
                    kinds={['attribute', 'event', 'consent', 'group']}
                />
            </div>
            <IssueList id={`${group.id}-issues`} issues={issues} />
        </div>
    );
}

function SectionCard({
    title,
    ariaLabel,
    toneClass,
    combinator,
    onCombinator,
    toggleDisabled,
    negated,
    onNegate,
    addButtons,
    emptyText,
    children,
}: {
    title: string;
    ariaLabel: string;
    toneClass: string;
    combinator: Combinator;
    onCombinator: (next: Combinator) => void;
    toggleDisabled?: boolean;
    negated?: boolean;
    onNegate?: (next: boolean) => void;
    addButtons: React.ReactNode;
    emptyText: string;
    children: React.ReactNode;
}) {
    const hasChildren = React.Children.count(children) > 0;
    return (
        <section aria-label={ariaLabel} className="rounded-md border border-border bg-card p-3 sm:p-4">
            <div className="flex flex-wrap items-center justify-between gap-2">
                <div className="flex flex-wrap items-center gap-2">
                    <CombinationSelect
                        label={`${title} combination`}
                        value={combinator}
                        onChange={onCombinator}
                        disabled={toggleDisabled}
                        toneClass={toneClass}
                    />
                    <span className="font-heading text-[14px] leading-5 font-semibold text-foreground">{title}</span>
                </div>
                <div className="flex items-center gap-1.5">
                    {negated !== undefined && onNegate ? (
                        <NegateButton
                            negated={negated}
                            onChange={onNegate}
                            disabled={toggleDisabled}
                            label={`Negate ${title.toLowerCase()} group`}
                        />
                    ) : null}
                    {addButtons}
                </div>
            </div>
            <div className="mt-3 flex flex-col gap-2">
                {hasChildren ? (
                    children
                ) : (
                    <p className="border border-dashed px-3 py-3 text-center text-xs text-muted-foreground">
                        {emptyText}
                    </p>
                )}
            </div>
        </section>
    );
}

function RootSections({ root, ctx }: { root: GroupDraft; ctx: BuilderContext }) {
    const detected = detectSections(root);
    if (!detected) {
        return null;
    }
    const rootIssues = issuesFor(ctx.issues, root.id);
    const bothSides = detected.profileChildren.length > 0 && detected.eventChildren.length > 0;

    const sectionAddButtons = (side: 'profile' | 'events') => {
        const group = side === 'profile' ? detected.profileGroup : detected.eventGroup;
        const targetChildren = group ? group.children.length : root.children.length;
        const append = (node: DraftNode) => ctx.onChange(appendToSection(ctx.root, side, node));
        const atLimit = limitTitleFor(ctx, targetChildren);
        // Depth of the group the new node lands in: the wrapped subgroup when
        // present, otherwise the root. An unwrapped leaf may later gain an
        // implicit section wrapper (+1), so groups need the extra level too.
        const targetDepth = group ? (nodeDepth(root, group.id) ?? 2) : 1;
        const canAddLeaf = canAddChildAtDepth(targetDepth, 'leaf');
        const canAddGroup = canAddChildAtDepth(targetDepth, 'group');
        const canAdd = !ctx.disabled && !atLimit;
        if (side === 'profile') {
            return (
                <div className="flex flex-wrap items-center gap-1.5">
                    <Button
                        type="button"
                        variant="outline"
                        size="xs"
                        disabled={!canAdd || !canAddLeaf}
                        title={
                            canAddLeaf
                                ? atLimit
                                : `Maximum nesting depth is ${RULE_LIMITS.maxDepth}: this condition would exceed it.`
                        }
                        onClick={() => append(newAttribute())}
                    >
                        <PlusIcon data-icon="inline-start" aria-hidden="true" /> Add Rule
                    </Button>
                    <Button
                        type="button"
                        variant="outline"
                        size="xs"
                        disabled={!canAdd || !canAddLeaf}
                        title={
                            canAddLeaf
                                ? atLimit
                                : `Maximum nesting depth is ${RULE_LIMITS.maxDepth}: this condition would exceed it.`
                        }
                        onClick={() => append(newConsent())}
                    >
                        <PlusIcon data-icon="inline-start" aria-hidden="true" /> Consent
                    </Button>
                    <Button
                        type="button"
                        variant="outline"
                        size="xs"
                        disabled={!canAdd || !canAddGroup}
                        title={
                            canAddGroup
                                ? atLimit
                                : `Maximum nesting depth is ${RULE_LIMITS.maxDepth}: a new group here would leave no room for its conditions.`
                        }
                        onClick={() => append(newGroup())}
                    >
                        <PlusIcon data-icon="inline-start" aria-hidden="true" /> Group
                    </Button>
                </div>
            );
        }
        return (
            <Button
                type="button"
                variant="outline"
                size="xs"
                disabled={!canAdd || !canAddLeaf}
                title={
                    canAddLeaf
                        ? atLimit
                        : `Maximum nesting depth is ${RULE_LIMITS.maxDepth}: this condition would exceed it.`
                }
                onClick={() => append(newEvent())}
            >
                <PlusIcon data-icon="inline-start" aria-hidden="true" /> Add Event Rule
            </Button>
        );
    };

    const toggleNegated = (group: GroupDraft | null) => {
        if (!group) {
            return undefined;
        }
        return (next: boolean) => {
            ctx.onChange(
                mapDraftNode(ctx.root, group.id, (current) =>
                    current.kind === 'group' ? { ...current, negated: next } : current,
                ),
            );
        };
    };

    return (
        <div role="group" aria-label="Segment rule" className="flex flex-col gap-3">
            <SectionCard
                title="Profile & Consent Criteria"
                ariaLabel="Profile and consent criteria"
                toneClass="bg-primary-tint text-on-primary-tint"
                combinator={detected.profileCombinator}
                onCombinator={(next) => ctx.onChange(setSectionCombinator(ctx.root, 'profile', next))}
                toggleDisabled={ctx.disabled || detected.profileChildren.length === 0}
                negated={detected.profileGroup ? detected.profileGroup.negated : undefined}
                onNegate={toggleNegated(detected.profileGroup)}
                addButtons={sectionAddButtons('profile')}
                emptyText="No profile or consent conditions yet. Add a rule to scope the audience."
            >
                {detected.profileChildren.map((child) => (
                    <NodeRow
                        key={child.id}
                        node={child}
                        ctx={ctx}
                        depth={detected.profileGroup ? (nodeDepth(root, detected.profileGroup.id) ?? 2) + 1 : 2}
                    />
                ))}
            </SectionCard>

            {bothSides ? (
                <div className="flex items-center gap-2 px-2">
                    <div className="h-px flex-1 bg-border" aria-hidden="true" />
                    <button
                        type="button"
                        aria-label={`Sections combined with ${detected.top === 'and' ? 'match all (AND)' : 'match any (OR)'}; activate to switch`}
                        title="Toggle how the two sections combine"
                        disabled={ctx.disabled}
                        onClick={() => ctx.onChange(setTopCombinator(ctx.root, detected.top === 'and' ? 'or' : 'and'))}
                        className="h-7 rounded-sm border border-border bg-card px-3 text-[12px] font-medium text-foreground hover:bg-muted disabled:opacity-50"
                    >
                        {detected.top === 'and' ? 'AND' : 'OR'}
                    </button>
                    <div className="h-px flex-1 bg-border" aria-hidden="true" />
                </div>
            ) : null}

            <SectionCard
                title="Event Stream Behavior"
                ariaLabel="Event stream behavior"
                toneClass="bg-info-tint text-on-info-tint"
                combinator={detected.eventCombinator}
                onCombinator={(next) => ctx.onChange(setSectionCombinator(ctx.root, 'events', next))}
                toggleDisabled={ctx.disabled || detected.eventChildren.length === 0}
                negated={detected.eventGroup ? detected.eventGroup.negated : undefined}
                onNegate={toggleNegated(detected.eventGroup)}
                addButtons={sectionAddButtons('events')}
                emptyText="No event conditions yet. Add an event rule to require recent behavior."
            >
                {detected.eventChildren.map((child) => (
                    <NodeRow
                        key={child.id}
                        node={child}
                        ctx={ctx}
                        depth={detected.eventGroup ? (nodeDepth(root, detected.eventGroup.id) ?? 2) + 1 : 2}
                    />
                ))}
            </SectionCard>

            <IssueList id={`${root.id}-issues`} issues={rootIssues} />
        </div>
    );
}

/** Unified root for negated, empty, or structurally mixed saved rules. */
function RootUnified({ root, ctx }: { root: GroupDraft; ctx: BuilderContext }) {
    const issues = issuesFor(ctx.issues, root.id);
    const update = (patch: Partial<GroupDraft>) => {
        ctx.onChange(
            mapDraftNode(ctx.root, root.id, (current) =>
                current.kind === 'group' ? { ...current, ...patch } : current,
            ),
        );
    };
    return (
        <section
            aria-label="Segment rule conditions"
            className={cn(
                'rounded-md border border-border bg-card p-3 sm:p-4',
                issues.some((issue) => issue.field === 'depth') && 'border-destructive/60',
            )}
        >
            <div className="flex flex-wrap items-center justify-between gap-2">
                <div className="flex flex-wrap items-center gap-2">
                    <CombinationSelect
                        label="Combine conditions"
                        value={root.combinator}
                        onChange={(next) => update({ combinator: next })}
                        disabled={ctx.disabled}
                    />
                    <span className="font-heading text-[14px] leading-5 font-semibold text-foreground">Conditions</span>
                </div>
                <NegateButton
                    negated={root.negated}
                    onChange={(next) => update({ negated: next })}
                    disabled={ctx.disabled}
                    label="Negate rule group"
                />
            </div>
            <div className="mt-3 flex flex-col gap-2">
                {root.children.length === 0 ? (
                    <p className="border border-dashed px-3 py-3 text-center text-xs text-muted-foreground">
                        No conditions yet. Add an attribute, event, or nested group.
                    </p>
                ) : (
                    root.children.map((child) => <NodeRow key={child.id} node={child} ctx={ctx} depth={2} />)
                )}
            </div>
            <div className="mt-3">
                <AddButtons
                    ctx={ctx}
                    targetGroupId={root.id}
                    targetChildren={root.children.length}
                    depth={1}
                    kinds={['attribute', 'event', 'consent', 'group']}
                />
            </div>
            <IssueList id={`${root.id}-issues`} issues={issues} />
        </section>
    );
}

/** Visual query builder for Segment Rule IR v1. */
export function RuleBuilder({
    root,
    onChange,
    issues = [],
    disabled = false,
    catalog = null,
    retentionDays,
}: RuleBuilderProps) {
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
        catalog,
        retentionDays,
        onChange,
    };
    const sectioned = detectSections(root) !== null;
    const attributeSuggestions = catalog && catalog.attributes.length > 0 ? catalog.attributes : COMMON_ATTRIBUTES;
    const eventSuggestions = catalog && catalog.events.length > 0 ? catalog.events : COMMON_EVENTS;

    return (
        <div className="flex flex-col gap-2">
            <datalist id={attributeListId}>
                {attributeSuggestions.map((attribute) => (
                    <option key={attribute} value={attribute} />
                ))}
            </datalist>
            <datalist id={eventListId}>
                {eventSuggestions.map((event) => (
                    <option key={event} value={event} />
                ))}
            </datalist>
            {sectioned ? <RootSections root={root} ctx={ctx} /> : <RootUnified root={root} ctx={ctx} />}
            <p className="text-xs text-muted-foreground">
                {catalog?.attributes.length && catalog.events.length
                    ? 'Suggestions come from a sample of active profiles and recent events.'
                    : 'When no fields are available, suggestions show examples.'}
                {' '}You can also type a custom name.
            </p>
            {retentionDays !== undefined ? (
                <p className="text-[11px] text-muted-foreground">
                    Event windows are limited to the {retentionDays}-day event retention. Expiry is checked
                    periodically; event-driven updates apply as data changes.
                </p>
            ) : null}
            <p className="text-[11px] text-muted-foreground">
                {stats.nodes} of {RULE_LIMITS.maxNodes} nodes · {stats.attributes} of{' '}
                {RULE_LIMITS.maxAttributePredicates} attribute conditions · {stats.events} of{' '}
                {RULE_LIMITS.maxEventPredicates} event conditions
            </p>
        </div>
    );
}
