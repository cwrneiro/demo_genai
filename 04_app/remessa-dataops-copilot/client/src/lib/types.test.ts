import { describe, expect, it } from 'vitest';
import { foldPart, type MessagePart, type StreamEvent } from './types';

/** Fold a sequence of stream events into ordered parts (mirrors routes.ts/App.tsx). */
function fold(events: StreamEvent[]): MessagePart[] {
  const parts: MessagePart[] = [];
  for (const e of events) foldPart(parts, e);
  return parts;
}

describe('foldPart', () => {
  it('merges consecutive text deltas into one run', () => {
    const parts = fold([
      { type: 'delta', text: 'O dashboard ' },
      { type: 'delta', text: 'está estranho.' },
    ]);
    expect(parts).toEqual([{ type: 'text', text: 'O dashboard está estranho.' }]);
  });

  it('updates a tool step in place (running → done) at its original position', () => {
    const parts = fold([
      { type: 'tool', step: { id: 'a', name: 'ops.recent_failed_runs', label: 'L', state: 'running' } },
      { type: 'tool', step: { id: 'a', name: 'ops.recent_failed_runs', label: 'L', state: 'done', detail: '3 falhas' } },
    ]);
    expect(parts).toHaveLength(1);
    expect(parts[0]).toEqual({
      type: 'tool',
      step: { id: 'a', name: 'ops.recent_failed_runs', label: 'L', state: 'done', detail: '3 falhas' },
    });
  });

  it('interleaves text and tools in the order events arrive', () => {
    const parts = fold([
      { type: 'delta', text: 'Vou checar. ' },
      { type: 'tool', step: { id: 'a', name: 't', label: 'L', state: 'running' } },
      { type: 'tool', step: { id: 'a', name: 't', label: 'L', state: 'done' } },
      { type: 'delta', text: 'Encontrei falhas. ' },
      { type: 'tool', step: { id: 'b', name: 'u', label: 'M', state: 'running' } },
      { type: 'delta', text: 'Resumo final.' },
    ]);
    expect(parts.map((p) => (p.type === 'text' ? `text:${p.text}` : `tool:${p.step.id}:${p.step.state}`))).toEqual([
      'text:Vou checar. ',
      'tool:a:done',
      'text:Encontrei falhas. ',
      'tool:b:running',
      'text:Resumo final.',
    ]);
  });

  it('ignores non-text/tool events', () => {
    const parts = fold([
      { type: 'status', text: 'pensando' },
      { type: 'citation', citation: { label: 'doc' } },
      { type: 'done' },
    ]);
    expect(parts).toEqual([]);
  });
});
