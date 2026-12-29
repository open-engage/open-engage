import * as React from 'react';
import { Link } from '@inertiajs/react';
import { ArrowRightIcon, CaretDownIcon, CheckIcon, PlugsConnectedIcon } from '@phosphor-icons/react';
import { usePermissions } from '../../lib/session';
import { cn } from '../../lib/utils';
import { Button } from '../ui/button';
import { setupSteps } from './setup';
import type { Milestone, SetupProgress } from './setup';

export function SetupGuide({ progress, ready }: { progress: SetupProgress | null; ready: boolean }) {
    const access = usePermissions();
    const guide = setupSteps(progress, access);
    const [selected, select] = React.useState<Milestone>();
    const [expanded, expand] = React.useState(Boolean(guide?.next));
    if (!guide) {
        return (
            <>
                <p className="mb-4 border p-4 text-sm" role="status">
                    Setup progress is unavailable.{' '}
                    <Link className="underline" href="/">
                        Refresh overview
                    </Link>
                </p>
                {!ready ? (
                    <p role="status" className="mb-4 border bg-warning-tint px-4 py-2 text-sm text-on-warning-tint">
                        Worker not ready or status unavailable — background evaluation and delivery may be delayed.{' '}
                        <a href="/readyz" className="underline">
                            Check readiness
                        </a>
                    </p>
                ) : null}
            </>
        );
    }
    const { steps, completed, next } = guide;
    const current = steps.find((step) => step.id === (selected ?? next)) ?? steps[0];
    return (
        <section className="mb-5 border bg-card" aria-labelledby="setup-title">
            <h2 id="setup-title">
                <button
                    type="button"
                    aria-expanded={expanded}
                    aria-controls="setup-details"
                    className="flex w-full items-center gap-3 px-4 py-3 text-left text-sm font-semibold hover:bg-muted/50 focus-visible:outline-2 focus-visible:outline-ring sm:px-5"
                    onClick={() => expand(!expanded)}
                >
                    Workspace setup
                    <span className="ml-auto text-xs font-normal text-muted-foreground tabular-nums">
                        {completed} of {steps.length} complete
                    </span>
                    <span aria-hidden="true" className="hidden gap-1 sm:flex">
                        {steps.map((step) => (
                            <span
                                key={step.id}
                                className={cn('h-1.5 w-6', step.done ? 'bg-success' : 'bg-muted')}
                            />
                        ))}
                    </span>
                    <CaretDownIcon aria-hidden="true" className={cn('size-4', expanded && 'rotate-180')} />
                </button>
            </h2>
            {!ready ? (
                <p role="status" className="border-t bg-warning-tint px-4 py-2 text-sm text-on-warning-tint sm:px-5">
                    Worker not ready or status unavailable — background evaluation and delivery may be delayed.{' '}
                    <a href="/readyz" className="underline">
                        Check readiness
                    </a>
                </p>
            ) : null}
            <div id="setup-details" hidden={!expanded}>
                <div className="grid border-t md:grid-cols-[minmax(16rem,32%)_1fr]">
                    <ol className="grid content-start border-b md:border-r md:border-b-0">
                        {steps.map((step, index) => (
                            <li key={step.id}>
                                <button
                                    type="button"
                                    aria-pressed={step.id === current.id}
                                    onClick={() => select(step.id)}
                                    className={cn(
                                        'flex w-full items-center gap-3 border-l-2 px-4 py-3 text-left text-sm focus-visible:outline-2 focus-visible:-outline-offset-2 focus-visible:outline-ring',
                                        step.id === current.id
                                            ? 'border-primary bg-primary-tint font-semibold text-on-primary-tint'
                                            : 'border-transparent hover:bg-muted',
                                    )}
                                >
                                    <span
                                        className={cn(
                                            'grid size-5 shrink-0 place-items-center rounded-full border font-mono text-xs',
                                            step.done ? 'border-success bg-success text-on-success' : 'border-current',
                                        )}
                                    >
                                        {step.done ? (
                                            <>
                                                <CheckIcon weight="bold" aria-hidden="true" />
                                                <span className="sr-only">Complete</span>
                                            </>
                                        ) : (
                                            index + 1
                                        )}
                                    </span>
                                    {step.title}
                                    <span className="ml-auto text-[10px] font-medium tracking-wide text-muted-foreground uppercase">
                                        {step.id === next ? 'Next' : step.track === 'data' ? 'Data' : 'Activation'}
                                    </span>
                                </button>
                            </li>
                        ))}
                    </ol>
                    <div className="min-w-0 px-5 py-5 sm:px-7" aria-live="polite">
                        <p className="mb-1 text-[11px] font-medium tracking-wide text-muted-foreground uppercase">
                            {current.track === 'data' ? 'Audience data path' : 'Activation path'}
                        </p>
                        <h3 className="text-lg font-semibold">{current.title}</h3>
                        <p className="mt-1 max-w-prose text-sm leading-6 text-muted-foreground">
                            {current.description}
                        </p>
                        {current.id === 'event' && !current.done && (
                            <details className="mt-3 text-xs">
                                <summary className="cursor-pointer font-semibold">
                                    Example request body for POST /v1/track
                                </summary>
                                <pre className="mt-2 overflow-auto bg-muted p-3">
                                    {JSON.stringify(
                                        {
                                            userId: 'demo_customer',
                                            messageId: 'demo_order_001',
                                            event: 'order_completed',
                                            properties: { currency: 'USD', total: 125 },
                                        },
                                        null,
                                        2,
                                    )}
                                </pre>
                                <p className="mt-2">
                                    Use a Bearer token in the Authorization header. Sending this example writes real
                                    data and may trigger journeys.
                                </p>
                            </details>
                        )}
                        <div className="mt-4 flex flex-wrap items-center gap-x-5 gap-y-3">
                            <Button size="sm" render={<Link href={current.href} />}>
                                {current.action} <ArrowRightIcon aria-hidden="true" />
                            </Button>
                            {current.href !== '/integrations' && (
                                <Link
                                    href="/integrations"
                                    className="inline-flex items-center gap-1.5 text-sm font-medium text-on-primary-tint hover:underline"
                                >
                                    <PlugsConnectedIcon aria-hidden="true" className="size-4" /> Browse integrations
                                </Link>
                            )}
                        </div>
                    </div>
                </div>
            </div>
        </section>
    );
}
