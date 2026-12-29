import { cn } from '../lib/utils';
import { IMPORT_STEP_LABELS, wizardStepReachable } from './imports/steps';

export { IMPORT_STEP_LABELS, wizardStepReachable };

export function ImportStepper({
    active,
    onSelect,
    completed = [],
    disabledSteps = [],
}: {
    /** Zero-based active step index. */
    active: number;
    onSelect?: (step: number) => void;
    completed?: number[];
    disabledSteps?: number[];
}) {
    return (
        <ol
            aria-label="Import steps"
            className="grid w-full max-w-full grid-cols-2 sm:flex sm:flex-wrap items-center gap-1 rounded-md border border-border bg-card p-1 sm:w-auto"
        >
            {IMPORT_STEP_LABELS.map((label, index) => {
                const isActive = index === active;
                const isDone = completed.includes(index) || index < active;
                const isDisabled = disabledSteps.includes(index);
                const content = (
                    <>
                        <span
                            aria-hidden="true"
                            className={cn(
                                'inline-flex size-4 shrink-0 items-center justify-center rounded-full text-[11px] leading-none tabular-nums',
                                isActive
                                    ? 'bg-primary text-primary-foreground'
                                    : isDone
                                      ? 'bg-success-tint text-on-success-tint'
                                      : 'bg-muted text-muted-foreground',
                            )}
                        >
                            {index + 1}
                        </span>
                        <span className="truncate">{label}</span>
                    </>
                );
                const className = cn(
                    'inline-flex h-8 w-full items-center justify-center gap-1.5 rounded-sm px-2 text-[12px] font-medium transition-colors sm:w-auto sm:justify-start sm:px-3',
                    isActive ? 'bg-primary-tint text-on-primary-tint' : 'text-muted-foreground hover:text-foreground',
                    isDisabled && 'pointer-events-none opacity-50',
                );
                return (
                    <li key={label} className="min-w-0 flex-1 sm:flex-none">
                        {onSelect && !isDisabled ? (
                            <button
                                type="button"
                                aria-current={isActive ? 'step' : undefined}
                                onClick={() => onSelect(index)}
                                className={className}
                            >
                                {content}
                            </button>
                        ) : (
                            <span aria-current={isActive ? 'step' : undefined} className={className}>
                                {content}
                            </span>
                        )}
                    </li>
                );
            })}
        </ol>
    );
}
