import type { SendRecord } from '../../lib/types';
import { cn } from '../../lib/utils';
import { Ts } from '../shared';
import { sendReasonView, type SendReasonTone } from './sendReason';

const TONE_CLASSES: Record<SendReasonTone, string> = {
    neutral: 'text-muted-foreground',
    info: 'text-on-info-tint',
    success: 'text-on-success-tint',
    warning: 'text-on-warning-tint',
    destructive: 'text-on-destructive-tint',
};

export function SendReason({ record, className }: { record: SendRecord; className?: string }) {
    const view = sendReasonView(record);

    return (
        <div className={cn('flex min-w-0 max-w-xs flex-col gap-0.5 whitespace-normal text-xs', className)}>
            <p className="flex min-w-0 flex-wrap items-center gap-x-1.5 gap-y-0.5">
                <span className={cn('font-medium', TONE_CLASSES[view.tone])}>{view.label}</span>
                {view.technical ? (
                    <span className="min-w-0 break-all font-mono text-[11px] text-muted-foreground">{view.technical}</span>
                ) : null}
            </p>
            <p className="break-words text-muted-foreground">
                {view.hint}
                {view.timing ? (
                    <>
                        {' '}
                        <span className="whitespace-nowrap">
                            {view.timing.label} <Ts value={view.timing.at} />
                        </span>
                    </>
                ) : null}
            </p>
        </div>
    );
}
