import { useState, type KeyboardEvent } from 'react';
import { ArrowUp, Square } from 'lucide-react';
import { Button, Textarea } from '@databricks/appkit-ui/react';

/** Message input. Enter sends, Shift+Enter newlines. Shows a stop button mid-stream. */
export function Composer({
  onSend,
  onStop,
  busy,
}: {
  onSend: (text: string) => void;
  onStop: () => void;
  busy: boolean;
}) {
  const [text, setText] = useState('');

  const submit = () => {
    const trimmed = text.trim();
    if (!trimmed || busy) return;
    onSend(trimmed);
    setText('');
  };

  const onKeyDown = (e: KeyboardEvent<HTMLTextAreaElement>) => {
    if (e.key === 'Enter' && !e.shiftKey) {
      e.preventDefault();
      submit();
    }
  };

  return (
    <div className="border-t border-border bg-background/80 px-4 py-3 backdrop-blur">
      <div className="mx-auto flex max-w-3xl items-end gap-2">
        <Textarea
          value={text}
          onChange={(e) => setText(e.target.value)}
          onKeyDown={onKeyDown}
          rows={1}
          placeholder="Pergunte sobre cargas, linhagem, drift, custos…"
          className="max-h-40 min-h-[44px] resize-none rounded-xl"
        />
        {busy ? (
          <Button variant="secondary" size="icon" className="h-11 w-11 shrink-0 rounded-xl" onClick={onStop}>
            <Square className="h-4 w-4" />
            <span className="sr-only">Parar</span>
          </Button>
        ) : (
          <Button
            size="icon"
            className="h-11 w-11 shrink-0 rounded-xl"
            onClick={submit}
            disabled={!text.trim()}
          >
            <ArrowUp className="h-5 w-5" />
            <span className="sr-only">Enviar</span>
          </Button>
        )}
      </div>
      <p className="mx-auto mt-1.5 max-w-3xl text-center text-[11px] text-muted-foreground">
        Remessa AI pode cometer erros. Confira as citações antes de agir.
      </p>
    </div>
  );
}
