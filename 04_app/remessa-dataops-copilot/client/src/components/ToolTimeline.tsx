import { useState } from 'react';
import { Check, X, Wrench, ChevronDown, ChevronRight } from 'lucide-react';
import { Spinner } from '@databricks/appkit-ui/react';
import type { ToolStep } from '../lib/types';

/** The status icon for a single step (running spinner / done check / error x). */
function StepIcon({ state }: { state: ToolStep['state'] }) {
  if (state === 'running') return <Spinner className="h-4 w-4 text-primary" />;
  if (state === 'done') {
    return (
      <span className="flex h-5 w-5 items-center justify-center rounded-full bg-success/15">
        <Check className="h-3.5 w-3.5 text-success" />
      </span>
    );
  }
  return (
    <span className="flex h-5 w-5 items-center justify-center rounded-full bg-destructive/15">
      <X className="h-3.5 w-3.5 text-destructive" />
    </span>
  );
}

/**
 * The agent's tool-routing timeline, rendered as a collapsible "chain of
 * thought" thread: each ops.* tool the supervisor invoked is a step on a
 * vertical rail, with live running/done state. This is the part of the UI that
 * turns the demo into a "platform tour".
 */
export function ToolTimeline({ steps }: { steps: ToolStep[] }) {
  const [open, setOpen] = useState(true);
  if (!steps.length) return null;
  return (
    <div className="mb-3">
      <button
        type="button"
        onClick={() => setOpen((o) => !o)}
        className="flex items-center gap-1.5 text-xs font-medium text-muted-foreground transition-colors hover:text-foreground"
      >
        {open ? <ChevronDown className="h-3.5 w-3.5" /> : <ChevronRight className="h-3.5 w-3.5" />}
        <Wrench className="h-3.5 w-3.5" />
        Passos do copiloto
      </button>

      {open && (
        <ol className="mt-2">
          {steps.map((step, i) => {
            const last = i === steps.length - 1;
            return (
              <li key={step.id} className="flex gap-3">
                {/* Status icon + the vertical rail connecting it to the next step. */}
                <div className="flex flex-col items-center">
                  <span className="flex h-5 w-5 shrink-0 items-center justify-center">
                    <StepIcon state={step.state} />
                  </span>
                  {!last && <span className="my-1 w-px flex-1 bg-border" />}
                </div>

                <div className={`min-w-0 ${last ? '' : 'pb-3'}`}>
                  <div className="text-sm font-medium text-foreground">{step.label}</div>
                  <code className="text-[11px] text-muted-foreground">{step.name}</code>
                  {step.detail && <div className="mt-0.5 text-[13px] text-muted-foreground">{step.detail}</div>}
                </div>
              </li>
            );
          })}
        </ol>
      )}
    </div>
  );
}
