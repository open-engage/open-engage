import type { ImportJob } from '../../lib/types';
import { cn } from '../../lib/utils';
import { dryRunCards, type DryRunTone } from './dryRunDiff';

const TONE_CLASSES: Record<DryRunTone, string> = {
    success: 'bg-success-tint text-on-success-tint',
    info: 'bg-info-tint text-on-info-tint',
    muted: 'bg-muted text-muted-foreground',
    destructive: 'bg-destructive-tint text-on-destructive-tint',
};

export function DryRunDiffCards({ job }: { job: ImportJob }) {
    return (
        <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-4">
            {dryRunCards(job).map((card) => (
                <article
                    key={card.label}
                    className={cn(
                        'flex flex-col gap-1 rounded-md border border-border bg-card p-4',
                        card.tone === 'destructive' && 'border-destructive/40',
                    )}
                >
                    <div className="flex items-center justify-between gap-2">
                        <span className="text-[12px] font-medium text-muted-foreground">{card.label}</span>
                        <span className={cn('rounded-sm px-2 py-1 text-[12px] leading-none', TONE_CLASSES[card.tone])}>
                            {card.tag}
                        </span>
                    </div>
                    <p className="font-heading text-[24px] leading-8 font-semibold tabular-nums">
                        {card.value.toLocaleString()}
                    </p>
                    <p
                        className={cn(
                            'text-[12px] tabular-nums',
                            card.tone === 'destructive' ? 'text-on-destructive-tint' : 'text-muted-foreground',
                        )}
                    >
                        {card.subtext}
                    </p>
                </article>
            ))}
        </div>
    );
}
