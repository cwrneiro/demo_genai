import type { MessagePart, ToolStep } from '../lib/types';
import { ToolTimeline } from './ToolTimeline';
import { Markdown } from './Markdown';

type Block =
  | { kind: 'text'; key: string; text: string }
  | { kind: 'tools'; key: string; steps: ToolStep[] };

/** Collapse the flat parts list into render blocks, merging consecutive tools. */
function toBlocks(parts: MessagePart[]): Block[] {
  const blocks: Block[] = [];
  parts.forEach((part, i) => {
    if (part.type === 'text') {
      blocks.push({ kind: 'text', key: `text-${i}`, text: part.text });
    } else {
      const last = blocks[blocks.length - 1];
      if (last && last.kind === 'tools') last.steps.push(part.step);
      else blocks.push({ kind: 'tools', key: part.step.id, steps: [part.step] });
    }
  });
  return blocks;
}

/**
 * Render an assistant turn's ordered parts: text runs as markdown bubbles and
 * runs of consecutive tool steps grouped into a single timeline box — so the
 * "Passos do copiloto" checklist still reads as a group while interleaving with
 * the text in the real order the agent produced it.
 */
export function MessageParts({ parts }: { parts: MessagePart[] }) {
  const blocks = toBlocks(parts);
  return (
    <div className="space-y-2">
      {blocks.map((block) =>
        block.kind === 'tools' ? (
          <ToolTimeline key={block.key} steps={block.steps} />
        ) : block.text.trim() ? (
          <div
            key={block.key}
            className="rounded-2xl border border-border bg-card px-4 py-2.5 text-card-foreground shadow-sm"
          >
            <Markdown>{block.text}</Markdown>
          </div>
        ) : null,
      )}
    </div>
  );
}
