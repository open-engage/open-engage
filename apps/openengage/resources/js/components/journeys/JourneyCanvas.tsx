import * as React from 'react';

import { CornersOutIcon, MinusIcon, PlusIcon } from '@phosphor-icons/react';

import { buildJourneyGraph, NODE_HEIGHT, NODE_WIDTH, nodeSummary, nodeTypeLabel } from '../../lib/journeyGraph';
import type { JourneyGraphNode } from '../../lib/journeyGraph';
import { cn } from '../../lib/utils';
import { Button } from '../ui/button';

export interface JourneyCanvasProps {
    nodes: unknown;
    edges: unknown;
    entryNodeId?: string | null;
    selectedNodeId?: string | null;
    warningNodeIds?: string[];
    nodeStats?: Record<string, string>;
    /** Increment to pan/focus a node externally (validation links). */
    focusRequest?: { nodeId: string; nonce: number } | null;
    onSelectNode?: (nodeId: string) => void;
}

const MIN_ZOOM = 0.35;
const MAX_ZOOM = 1.8;
const VIEWPORT_PADDING = 24;

function clampZoom(value: number): number {
    return Math.min(MAX_ZOOM, Math.max(MIN_ZOOM, Math.round(value * 100) / 100));
}

function traversalTarget(nodes: JourneyGraphNode[], currentId: string, key: string): string | null {
    const current = nodes.find((node) => node.id === currentId);
    if (!current) return nodes[0]?.id ?? null;
    const ordered = [...nodes].sort((a, b) => a.level - b.level || a.x - b.x);
    if (key === 'Home') return ordered[0]?.id ?? null;
    if (key === 'End') return ordered[ordered.length - 1]?.id ?? null;
    if (key === 'ArrowDown' || key === 'ArrowUp') {
        const dir = key === 'ArrowDown' ? 1 : -1;
        const candidates = nodes
            .filter((node) => (node.level - current.level) * dir > 0)
            .sort(
                (a, b) =>
                    Math.abs(a.level - current.level) - Math.abs(b.level - current.level) ||
                    Math.abs(a.x - current.x) - Math.abs(b.x - current.x),
            );
        return candidates[0]?.id ?? currentId;
    }
    if (key === 'ArrowRight' || key === 'ArrowLeft') {
        const dir = key === 'ArrowRight' ? 1 : -1;
        const siblings = nodes.filter((node) => node.level === current.level).sort((a, b) => a.x - b.x);
        const index = siblings.findIndex((node) => node.id === currentId);
        const next = siblings[index + dir];
        if (next) return next.id;
        const candidates = nodes
            .filter((node) => (node.x - current.x) * dir > 0)
            .sort((a, b) => Math.abs(a.x - current.x) - Math.abs(b.x - current.x));
        return candidates[0]?.id ?? currentId;
    }
    return null;
}

function typeBadgeClass(type: string): string {
    if (type === 'trigger') return 'bg-primary-tint text-on-primary-tint';
    if (type === 'condition' || type === 'ab_split') return 'bg-info-tint text-on-info-tint';
    if (type === 'send_email' || type === 'send_sms' || type === 'send_push' || type === 'send_in_app') {
        return 'bg-success-tint text-on-success-tint';
    }
    return 'bg-muted text-muted-foreground';
}

export function JourneyCanvas({
    nodes,
    edges,
    entryNodeId,
    selectedNodeId,
    warningNodeIds = [],
    nodeStats = {},
    focusRequest,
    onSelectNode,
}: JourneyCanvasProps) {
    const graph = React.useMemo(() => buildJourneyGraph(nodes, edges, entryNodeId), [nodes, edges, entryNodeId]);
    const containerRef = React.useRef<HTMLDivElement>(null);
    const nodeRefs = React.useRef(new Map<string, HTMLButtonElement>());
    const [zoom, setZoom] = React.useState(1);
    const [offset, setOffset] = React.useState({ x: 0, y: 0 });
    const [dragging, setDragging] = React.useState(false);
    const [showMinimap, setShowMinimap] = React.useState(false);
    const [containerSize, setContainerSize] = React.useState({ width: 800, height: 560 });
    const userAdjustedRef = React.useRef(false);
    const fittedEntryRef = React.useRef<string | null>(null);
    const dragRef = React.useRef<{
        pointerId: number;
        startX: number;
        startY: number;
        originX: number;
        originY: number;
    } | null>(null);

    const selected = selectedNodeId ?? entryNodeId ?? graph.nodes[0]?.id ?? null;

    const fitView = React.useCallback(() => {
        const container = containerRef.current;
        if (!container) return;
        const width = container.clientWidth || 800;
        const height = container.clientHeight || 560;
        const nextZoom = clampZoom(
            Math.min(
                1,
                (width - VIEWPORT_PADDING * 2) / Math.max(graph.width, 1),
                (height - VIEWPORT_PADDING * 2) / Math.max(graph.height, 1),
            ),
        );
        setZoom(nextZoom);
        setOffset({
            x: Math.max(VIEWPORT_PADDING, (width - graph.width * nextZoom) / 2),
            y: Math.max(VIEWPORT_PADDING, (height - graph.height * nextZoom) / 2),
        });
    }, [graph.width, graph.height]);

    const panToNode = React.useCallback(
        (nodeId: string) => {
            const container = containerRef.current;
            const node = graph.nodes.find((candidate) => candidate.id === nodeId);
            if (!container || !node) return;
            const width = container.clientWidth || containerSize.width;
            const height = container.clientHeight || containerSize.height;
            setOffset({
                x: width / 2 - (node.x + NODE_WIDTH / 2) * zoom,
                y: height / 2 - (node.y + NODE_HEIGHT / 2) * zoom,
            });
        },
        [graph.nodes, zoom, containerSize.width, containerSize.height],
    );

    /** Pans only when the node sits outside the visible viewport. */
    const ensureNodeVisible = React.useCallback(
        (nodeId: string) => {
            const container = containerRef.current;
            const node = graph.nodes.find((candidate) => candidate.id === nodeId);
            if (!container || !node) return;
            const width = container.clientWidth || containerSize.width;
            const height = container.clientHeight || containerSize.height;
            const left = node.x * zoom + offset.x;
            const top = node.y * zoom + offset.y;
            const right = left + NODE_WIDTH * zoom;
            const bottom = top + NODE_HEIGHT * zoom;
            const padding = 48;
            if (left < padding || top < padding || right > width - padding || bottom > height - padding) {
                panToNode(nodeId);
            }
        },
        [graph.nodes, zoom, offset, containerSize.width, containerSize.height, panToNode],
    );

    // Measure the container so the minimap viewport and fit stay accurate
    // after layout settles and on window resizes (until the user pans/zooms).
    React.useEffect(() => {
        const container = containerRef.current;
        if (!container || typeof ResizeObserver === 'undefined') {
            return;
        }
        const observer = new ResizeObserver((entries) => {
            const rect = entries[0]?.contentRect;
            if (rect && rect.width > 0 && rect.height > 0) {
                setContainerSize({ width: rect.width, height: rect.height });
            }
        });
        observer.observe(container);
        return () => observer.disconnect();
    }, []);

    // Fit the whole graph (trigger through exit) into view on open; after
    // that, only resize-before-interaction or the Fit button re-fits.
    const entryKey = entryNodeId ?? graph.nodes[0]?.id ?? null;
    React.useEffect(() => {
        if (fittedEntryRef.current === entryKey) {
            return;
        }
        fittedEntryRef.current = entryKey;
        userAdjustedRef.current = false;
        const frame = window.requestAnimationFrame(fitView);
        return () => window.cancelAnimationFrame(frame);
    }, [entryKey, fitView]);

    React.useEffect(() => {
        if (userAdjustedRef.current) {
            return;
        }
        const frame = window.requestAnimationFrame(fitView);
        return () => window.cancelAnimationFrame(frame);
    }, [containerSize.width, containerSize.height, fitView]);

    React.useEffect(() => {
        if (!focusRequest) return;
        onSelectNode?.(focusRequest.nodeId);
        window.requestAnimationFrame(() => {
            panToNode(focusRequest.nodeId);
            nodeRefs.current.get(focusRequest.nodeId)?.focus();
        });
        // eslint-disable-next-line react-hooks/exhaustive-deps
    }, [focusRequest?.nonce]);

    if (graph.nodes.length === 0) {
        return (
            <div className="flex min-h-80 items-center justify-center border border-dashed border-border p-6 text-sm text-muted-foreground">
                No nodes defined. Add a trigger, steps, and an exit from the inspector.
            </div>
        );
    }

    const outgoing = new Map<string, string[]>();
    for (const edge of graph.edges) {
        const list = outgoing.get(edge.from) ?? [];
        list.push(edge.to);
        outgoing.set(edge.from, list);
    }

    const focusNode = (id: string | null) => {
        if (!id) return;
        onSelectNode?.(id);
        ensureNodeVisible(id);
        window.requestAnimationFrame(() => nodeRefs.current.get(id)?.focus());
    };

    const onNodeKeyDown = (event: React.KeyboardEvent<HTMLButtonElement>, nodeId: string) => {
        const next = traversalTarget(graph.nodes, nodeId, event.key);
        if (next) {
            event.preventDefault();
            event.stopPropagation();
            focusNode(next);
        }
    };

    const adjustZoom = (next: number) => {
        userAdjustedRef.current = true;
        setZoom(clampZoom(next));
    };

    const onPointerDown = (event: React.PointerEvent<HTMLDivElement>) => {
        const target = event.target as HTMLElement;
        if (target.closest('button') || target.closest('[data-canvas-control]')) return;
        userAdjustedRef.current = true;
        dragRef.current = {
            pointerId: event.pointerId,
            startX: event.clientX,
            startY: event.clientY,
            originX: offset.x,
            originY: offset.y,
        };
        event.currentTarget.setPointerCapture(event.pointerId);
        setDragging(true);
    };

    const onPointerMove = (event: React.PointerEvent<HTMLDivElement>) => {
        const drag = dragRef.current;
        if (!drag || drag.pointerId !== event.pointerId) return;
        setOffset({
            x: drag.originX + (event.clientX - drag.startX),
            y: drag.originY + (event.clientY - drag.startY),
        });
    };

    const endDrag = (event: React.PointerEvent<HTMLDivElement>) => {
        if (dragRef.current?.pointerId === event.pointerId) {
            dragRef.current = null;
            setDragging(false);
        }
    };

    const minimapScale = Math.min(150 / Math.max(graph.width, 1), 84 / Math.max(graph.height, 1));
    const viewport = {
        x: -offset.x / zoom,
        y: -offset.y / zoom,
        width: containerSize.width / zoom,
        height: containerSize.height / zoom,
    };

    return (
        <div className="relative">
            <div
                ref={containerRef}
                role="application"
                aria-label="Journey graph canvas. Drag to pan, use the zoom controls, or focus a node and use arrow keys to move between nodes."
                className={cn(
                    'journey-dot-grid relative h-[calc(100vh-320px)] max-h-[820px] min-h-[420px] w-full touch-none overflow-hidden bg-background',
                    dragging ? 'cursor-grabbing' : 'cursor-grab',
                )}
                onPointerDown={onPointerDown}
                onPointerMove={onPointerMove}
                onPointerUp={endDrag}
                onPointerCancel={endDrag}
            >
                <div
                    data-canvas-bg="true"
                    className="absolute top-0 left-0 origin-top-left"
                    style={{
                        width: graph.width,
                        height: graph.height,
                        transform: `translate(${offset.x}px, ${offset.y}px) scale(${zoom})`,
                    }}
                >
                    <svg
                        width={graph.width}
                        height={graph.height}
                        viewBox={`0 0 ${graph.width} ${graph.height}`}
                        className="pointer-events-none absolute inset-0"
                        aria-hidden="true"
                    >
                        <defs>
                            <marker
                                id="journey-edge-arrow"
                                viewBox="0 0 10 10"
                                refX="8"
                                refY="5"
                                markerWidth="5"
                                markerHeight="5"
                                orient="auto-start-reverse"
                            >
                                <path d="M 0 1 L 10 5 L 0 9 z" fill="var(--muted-foreground)" />
                            </marker>
                        </defs>
                        {graph.edges.map((edge, index) => {
                            const midX = (edge.x1 + edge.x2) / 2;
                            const midY = (edge.y1 + edge.y2) / 2 - 6;
                            return (
                                <g key={`${edge.from}-${edge.to}-${edge.label}-${index}`}>
                                    <path
                                        d={edge.path}
                                        fill="none"
                                        stroke="var(--border)"
                                        strokeWidth={1.25}
                                        markerEnd="url(#journey-edge-arrow)"
                                    />
                                    <text
                                        x={midX}
                                        y={midY}
                                        textAnchor="middle"
                                        fontSize={10}
                                        fill="var(--muted-foreground)"
                                        style={{ paintOrder: 'stroke', stroke: 'var(--card)', strokeWidth: 4 }}
                                    >
                                        {edge.label}
                                    </text>
                                </g>
                            );
                        })}
                    </svg>

                    {graph.nodes.map((node) => {
                        const isSelected = selected === node.id;
                        const isEntry = entryNodeId === node.id;
                        const isWarning = warningNodeIds.includes(node.id);
                        return (
                            <button
                                key={node.id}
                                ref={(element) => {
                                    if (element) nodeRefs.current.set(node.id, element);
                                    else nodeRefs.current.delete(node.id);
                                }}
                                type="button"
                                tabIndex={isSelected ? 0 : -1}
                                aria-pressed={isSelected}
                                onKeyDown={(event) => onNodeKeyDown(event, node.id)}
                                onClick={() => onSelectNode?.(node.id)}
                                style={{
                                    left: node.x,
                                    top: node.y,
                                    width: NODE_WIDTH,
                                    height: NODE_HEIGHT,
                                }}
                                className={cn(
                                    'absolute flex flex-col justify-between overflow-hidden rounded-md border bg-card p-3 text-left transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring',
                                    isSelected
                                        ? 'border-2 border-primary shadow-sm'
                                        : isWarning
                                          ? 'border-warning hover:border-primary'
                                          : 'border-border hover:border-primary',
                                )}
                            >
                                <div className="flex items-center justify-between gap-2">
                                    <span
                                        className={cn(
                                            'truncate rounded-sm px-2 py-1 text-[11px] leading-none font-medium',
                                            isWarning
                                                ? 'bg-warning-tint text-on-warning-tint'
                                                : typeBadgeClass(node.type),
                                        )}
                                    >
                                        {nodeTypeLabel(node.type)}
                                    </span>
                                    <span className="shrink-0 font-mono text-[11px] text-muted-foreground tabular-nums">
                                        {nodeStats[node.id] ??
                                            (isEntry ? 'entry' : `${(outgoing.get(node.id) ?? []).length} out`)}
                                    </span>
                                </div>
                                <div className="min-w-0">
                                    <p className="truncate text-[13px] font-semibold text-foreground">
                                        {node.name ?? node.id}
                                    </p>
                                    <p
                                        className={cn(
                                            'mt-0.5 line-clamp-1 text-[11px]',
                                            isWarning ? 'text-on-warning-tint' : 'text-muted-foreground',
                                        )}
                                    >
                                        {nodeSummary(node.raw)}
                                    </p>
                                </div>
                            </button>
                        );
                    })}
                </div>

                <div
                    data-canvas-control
                    className="absolute bottom-4 left-4 flex h-9 items-center gap-1 rounded-md border border-border bg-card px-2 shadow-md"
                >
                    <button
                        type="button"
                        aria-label="Zoom out"
                        onClick={() => adjustZoom(zoom - 0.1)}
                        className="inline-flex size-7 items-center justify-center rounded-sm text-foreground hover:bg-muted focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                    >
                        <MinusIcon className="size-4" aria-hidden="true" />
                    </button>
                    <span
                        className="w-12 text-center font-mono text-[12px] text-foreground tabular-nums"
                        aria-live="polite"
                    >
                        {Math.round(zoom * 100)}%
                    </span>
                    <button
                        type="button"
                        aria-label="Zoom in"
                        onClick={() => adjustZoom(zoom + 0.1)}
                        className="inline-flex size-7 items-center justify-center rounded-sm text-foreground hover:bg-muted focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                    >
                        <PlusIcon className="size-4" aria-hidden="true" />
                    </button>
                    <span className="mx-1 h-4 w-px bg-border" aria-hidden="true" />
                    <Button
                        type="button"
                        variant="ghost"
                        size="icon-xs"
                        aria-label="Fit graph to canvas"
                        title="Fit graph"
                        onClick={() => {
                            userAdjustedRef.current = false;
                            fitView();
                        }}
                    >
                        <CornersOutIcon aria-hidden="true" />
                    </Button>
                    <button
                        type="button"
                        aria-pressed={showMinimap}
                        onClick={() => setShowMinimap((value) => !value)}
                        className="h-7 rounded-sm px-2 text-[11px] font-medium text-foreground hover:bg-muted focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                    >
                        Minimap
                    </button>
                </div>

                {showMinimap ? (
                    <div
                        data-canvas-control
                        aria-hidden="true"
                        className="pointer-events-none absolute right-4 bottom-4 border border-border bg-card/95 p-1 shadow-md"
                    >
                        <svg width={160} height={94} viewBox={`0 0 ${160} ${94}`}>
                            <rect x="0" y="0" width="160" height="94" fill="transparent" />
                            {graph.edges.map((edge, index) => (
                                <line
                                    key={`mini-edge-${index}`}
                                    x1={edge.x1 * minimapScale}
                                    y1={edge.y1 * minimapScale}
                                    x2={edge.x2 * minimapScale}
                                    y2={edge.y2 * minimapScale}
                                    stroke="var(--border)"
                                    strokeWidth={1}
                                />
                            ))}
                            {graph.nodes.map((node) => (
                                <rect
                                    key={`mini-${node.id}`}
                                    x={node.x * minimapScale}
                                    y={node.y * minimapScale}
                                    width={NODE_WIDTH * minimapScale}
                                    height={NODE_HEIGHT * minimapScale}
                                    fill={node.id === selected ? 'var(--primary)' : 'var(--muted)'}
                                    opacity={node.id === selected ? 0.85 : 0.6}
                                />
                            ))}
                            <rect
                                x={viewport.x * minimapScale}
                                y={viewport.y * minimapScale}
                                width={viewport.width * minimapScale}
                                height={viewport.height * minimapScale}
                                fill="none"
                                stroke="var(--foreground)"
                                strokeWidth={1}
                            />
                        </svg>
                        <span className="mt-0.5 block text-center text-[9px] tracking-wide text-muted-foreground uppercase">
                            Minimap
                        </span>
                    </div>
                ) : null}
            </div>
        </div>
    );
}
