/**
 * Sectioned view over a segment rule root group.
 *
 * The reference builder shows two titled sections — profile/consent criteria
 * and event stream behavior — joined by a top-level AND/OR connector. Those
 * sections are only honest when they map to real nested groups in the Rule
 * IR: root(top) [ profileGroup(pComb) [...], eventGroup(eComb) [...] ].
 *
 * Saved flat roots stay flat until the user actually diverges a section
 * combinator from the top combinator; at that point only the diverging side
 * is wrapped in a nested group, so opening a saved rule never changes its
 * meaning and untouched rules round-trip byte-for-byte. Roots that are
 * negated or contain mixed groups are not sectioned — the builder renders
 * them as one unified group instead.
 */

import { addChild, newGroup } from './model';
import type { DraftNode, GroupDraft } from './model';

export type Combinator = 'and' | 'or';
export type SectionKind = 'profile' | 'events';

export interface DetectedSections {
    /** How the two sections combine (the root group combinator). */
    top: Combinator;
    /** Effective combinator of the profile side (top when unwrapped/flat). */
    profileCombinator: Combinator;
    /** Effective combinator of the event side (top when unwrapped/flat). */
    eventCombinator: Combinator;
    /** Wrapped profile subgroup, or null when the side is flat leaves. */
    profileGroup: GroupDraft | null;
    /** Wrapped event subgroup, or null when the side is flat leaves. */
    eventGroup: GroupDraft | null;
    /** Profile-side children with any subgroup unwrapped. */
    profileChildren: DraftNode[];
    /** Event-side children with any subgroup unwrapped. */
    eventChildren: DraftNode[];
}

function containsEvent(node: DraftNode): boolean {
    if (node.kind === 'event') {
        return true;
    }
    if (node.kind === 'group') {
        return node.children.some(containsEvent);
    }
    return false;
}

function containsProfile(node: DraftNode): boolean {
    if (node.kind === 'attribute' || node.kind === 'consent') {
        return true;
    }
    if (node.kind === 'group') {
        return node.children.some(containsProfile);
    }
    return false;
}

type Side = SectionKind | 'mixed' | 'empty';

function sideOf(node: DraftNode): Side {
    const hasEvent = containsEvent(node);
    const hasProfile = containsProfile(node);
    if (hasEvent && hasProfile) {
        return 'mixed';
    }
    if (hasEvent) {
        return 'events';
    }
    if (hasProfile) {
        return 'profile';
    }
    return 'empty';
}

/** Partitions flat leaf children into profile vs event sides (display order only). */
export function partitionChildren(children: DraftNode[]): {
    profile: DraftNode[];
    events: DraftNode[];
} {
    const profile: DraftNode[] = [];
    const events: DraftNode[] = [];
    for (const child of children) {
        if (sideOf(child) === 'events') {
            events.push(child);
        } else {
            profile.push(child);
        }
    }
    return { profile, events };
}

/**
 * Recognises sectioned roots: flat leaves, one wrapped subgroup per side, or
 * a flat side next to a wrapped side. Returns null for negated roots, mixed
 * groups, multiple groups per side, and empty roots (render unified instead).
 */
export function detectSections(root: GroupDraft): DetectedSections | null {
    if (root.negated || root.children.length === 0) {
        return null;
    }
    let profileGroup: GroupDraft | null = null;
    let eventGroup: GroupDraft | null = null;
    const profileChildren: DraftNode[] = [];
    const eventChildren: DraftNode[] = [];
    let seenEventSide = false;

    for (const child of root.children) {
        let side = sideOf(child);
        if (side === 'empty' && child.kind === 'group') {
            // A just-added empty subgroup belongs to the profile side; keeping
            // it there avoids flipping the whole builder to the unified view.
            side = 'profile';
        }
        if (side === 'mixed' || side === 'empty') {
            return null;
        }
        if (child.kind === 'group') {
            if (child.negated) {
                // A negated subgroup can never be flattened into the root
                // without dropping its NOT; render the rule unified instead.
                return null;
            }
            if (seenEventSide && side === 'profile') {
                return null;
            }
            if (side === 'profile') {
                if (profileGroup || profileChildren.length > 0) {
                    return null;
                }
                profileGroup = child;
                profileChildren.push(...child.children);
            } else {
                if (eventGroup || eventChildren.length > 0) {
                    return null;
                }
                eventGroup = child;
                eventChildren.push(...child.children);
            }
        } else if (side === 'profile') {
            if (profileGroup) {
                return null;
            }
            profileChildren.push(child);
        } else {
            if (eventGroup) {
                return null;
            }
            eventChildren.push(child);
        }
        if (side === 'events') {
            seenEventSide = true;
        }
    }

    return {
        top: root.combinator,
        profileCombinator: profileGroup ? profileGroup.combinator : root.combinator,
        eventCombinator: eventGroup ? eventGroup.combinator : root.combinator,
        profileGroup,
        eventGroup,
        profileChildren,
        eventChildren,
    };
}

function wrapSide(
    existing: GroupDraft | null,
    combinator: Combinator,
    top: Combinator,
    children: DraftNode[],
): DraftNode[] {
    if (children.length === 0) {
        return [];
    }
    if (combinator === top && !existing?.negated) {
        return children;
    }
    if (existing) {
        // A negated group keeps its own combinator and wrapper; flattening
        // or re-combining it here would silently drop the NOT.
        return [{ ...existing, combinator: existing.negated ? existing.combinator : combinator, children }];
    }
    return [newGroup({ combinator, children })];
}

/**
 * Rebuilds the root with independent section combinators. A side is wrapped
 * in a nested group only when its combinator differs from the top connector,
 * so the result is semantically identical to the input whenever all three
 * combinators agree. Negated or non-sectionable roots are returned unchanged.
 */
export function materializeSections(
    root: GroupDraft,
    next: { top: Combinator; profile: Combinator; events: Combinator },
): GroupDraft {
    if (root.negated) {
        return root;
    }
    const detected = detectSections(root);
    let profileChildren: DraftNode[];
    let eventChildren: DraftNode[];
    let profileGroup: GroupDraft | null = null;
    let eventGroup: GroupDraft | null = null;
    if (detected) {
        profileChildren = detected.profileChildren;
        eventChildren = detected.eventChildren;
        profileGroup = detected.profileGroup;
        eventGroup = detected.eventGroup;
    } else {
        // Flat roots with group children are complex; only partition leaves.
        if (root.children.some((child) => child.kind === 'group')) {
            return root;
        }
        const partitioned = partitionChildren(root.children);
        profileChildren = partitioned.profile;
        eventChildren = partitioned.events;
    }
    return {
        ...root,
        combinator: next.top,
        children: [
            ...wrapSide(profileGroup, next.profile, next.top, profileChildren),
            ...wrapSide(eventGroup, next.events, next.top, eventChildren),
        ],
    };
}

export function setSectionCombinator(root: GroupDraft, side: SectionKind, combinator: Combinator): GroupDraft {
    const detected = detectSections(root);
    if (!detected) {
        return materializeSections(root, {
            top: root.combinator,
            profile: side === 'profile' ? combinator : root.combinator,
            events: side === 'events' ? combinator : root.combinator,
        });
    }
    return materializeSections(root, {
        top: detected.top,
        profile: side === 'profile' ? combinator : detected.profileCombinator,
        events: side === 'events' ? combinator : detected.eventCombinator,
    });
}

export function setTopCombinator(root: GroupDraft, top: Combinator): GroupDraft {
    const detected = detectSections(root);
    if (!detected) {
        return materializeSections(root, { top, profile: root.combinator, events: root.combinator });
    }
    return materializeSections(root, {
        top,
        profile: detected.profileCombinator,
        events: detected.eventCombinator,
    });
}

/**
 * Drops section groups left empty by deletions and unwraps sides whose
 * combinator converged back to the top connector. No-op for flat roots and
 * for roots the sectioned view does not own.
 */
export function normalizeSections(root: GroupDraft): GroupDraft {
    // An emptied wrapper has no leaves left to identify its section.
    // Remove it before detection, otherwise it can be mistaken for a
    // second profile group and prevent the remaining rules from saving.
    const remaining = root.children.filter((node) => node.kind !== 'group' || node.negated || node.children.length > 0);
    if (remaining.length !== root.children.length && !root.negated) {
        return normalizeSections({ ...root, children: remaining });
    }
    const detected = detectSections(root);
    if (!detected || (!detected.profileGroup && !detected.eventGroup)) {
        return root;
    }
    return materializeSections(root, {
        top: detected.top,
        profile: detected.profileCombinator,
        events: detected.eventCombinator,
    });
}

/** Appends a node to one section, inside its subgroup when wrapped. */
export function appendToSection(root: GroupDraft, side: SectionKind, node: DraftNode): GroupDraft {
    const detected = detectSections(root);
    if (!detected) {
        return addChild(root, root.id, node);
    }
    const group = side === 'profile' ? detected.profileGroup : detected.eventGroup;
    if (group) {
        return addChild(root, group.id, node);
    }
    if (side === 'events') {
        return addChild(root, root.id, node);
    }
    const boundary = root.children.findIndex((child) => sideOf(child) === 'events');
    if (boundary < 0) {
        return addChild(root, root.id, node);
    }
    const children = [...root.children];
    children.splice(boundary, 0, node);
    return { ...root, children };
}

// ---------------------------------------------------------------------------
// Depth accounting (mirrors validateDraft: root depth 1, children +1 each)
// ---------------------------------------------------------------------------

export const MAX_RULE_DEPTH = 8;

/** Depth of a node in the draft tree (root = 1), or null when not found. */
export function nodeDepth(root: GroupDraft, nodeId: string): number | null {
    function walk(node: DraftNode, depth: number): number | null {
        if (node.id === nodeId) {
            return depth;
        }
        if (node.kind !== 'group') {
            return null;
        }
        for (const child of node.children) {
            const found = walk(child, depth + 1);
            if (found !== null) {
                return found;
            }
        }
        return null;
    }
    return walk(root, 1);
}

/**
 * Whether a child may be added under a group at `groupDepth`: a leaf must
 * land within the limit, and a new group must also leave room for the
 * leaves it will eventually hold (including any implicit section wrapper
 * added around it later).
 */
export function canAddChildAtDepth(groupDepth: number, kind: 'leaf' | 'group'): boolean {
    return kind === 'leaf' ? groupDepth + 1 <= MAX_RULE_DEPTH : groupDepth + 2 <= MAX_RULE_DEPTH;
}

/** Deepest leaf depth inside a subtree rooted at `depth`. */
export function subtreeMaxDepth(node: DraftNode, depth = 1): number {
    if (node.kind !== 'group') {
        return depth;
    }
    if (node.children.length === 0) {
        return depth;
    }
    return Math.max(...node.children.map((child) => subtreeMaxDepth(child, depth + 1)));
}
