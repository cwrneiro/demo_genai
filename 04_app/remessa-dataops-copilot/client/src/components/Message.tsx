import { Bot, User, Quote } from 'lucide-react';
import { Badge } from '@databricks/appkit-ui/react';
import type { ChatMessage } from '../lib/types';
import { ToolTimeline } from './ToolTimeline';
import { MessageParts } from './MessageParts';

/** A single chat turn. Assistant turns also render the tool timeline + citations. */
export function Message({ message }: { message: ChatMessage }) {
  const isUser = message.role === 'user';
  return (
    <div className={`flex gap-3 ${isUser ? 'flex-row-reverse' : ''}`}>
      <div
        className={`flex h-8 w-8 shrink-0 items-center justify-center rounded-full ${
          isUser ? 'bg-secondary text-secondary-foreground' : 'bg-primary text-primary-foreground'
        }`}
      >
        {isUser ? <User className="h-4 w-4" /> : <Bot className="h-4 w-4" />}
      </div>

      <div className={`min-w-0 max-w-[min(46rem,85%)] ${isUser ? 'items-end' : ''}`}>
        {isUser ? (
          <div className="rounded-2xl bg-primary px-4 py-2.5 text-primary-foreground">
            <div className="answer-prose text-[15px]">{message.content || ' '}</div>
          </div>
        ) : message.parts ? (
          <MessageParts parts={message.parts} />
        ) : (
          // Legacy fallback: rows persisted before the ordered `parts` model.
          <>
            {message.tools && <ToolTimeline steps={message.tools} />}
            <div className="rounded-2xl border border-border bg-card px-4 py-2.5 text-card-foreground shadow-sm">
              <div className="answer-prose text-[15px]">{message.content || ' '}</div>
            </div>
          </>
        )}

        {!isUser && message.citations && message.citations.length > 0 && (
          <div className="mt-2 flex flex-wrap items-center gap-1.5">
            <Quote className="h-3.5 w-3.5 text-muted-foreground" />
            {message.citations.map((c) =>
              c.href ? (
                <a key={c.label} href={c.href} target="_blank" rel="noreferrer">
                  <Badge variant="secondary" className="cursor-pointer hover:bg-secondary/70">
                    {c.label}
                  </Badge>
                </a>
              ) : (
                <Badge key={c.label} variant="secondary">
                  {c.label}
                </Badge>
              ),
            )}
          </div>
        )}
      </div>
    </div>
  );
}
