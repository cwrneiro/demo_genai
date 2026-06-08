import { Sparkles, Activity, GitBranch, TrendingDown, DollarSign } from 'lucide-react';
import { Landmark } from 'lucide-react';

const SUGGESTIONS = [
  {
    icon: Activity,
    text: 'O dashboard de corridor economics tá estranho hoje de manhã. O que aconteceu?',
  },
  { icon: GitBranch, text: 'Quais tabelas alimentam o fato de transações? Mostre a linhagem.' },
  { icon: TrendingDown, text: 'Teve drift em alguma coluna de gold.fact_transactions hoje?' },
  { icon: DollarSign, text: 'Quanto custou o job remessa_nightly_loads nos últimos 7 dias?' },
];

/** Empty-state hero + suggested prompts (pt-BR), shown before the first turn. */
export function Welcome({ onPick }: { onPick: (text: string) => void }) {
  return (
    <div className="mx-auto flex max-w-2xl flex-col items-center px-6 py-16 text-center">
      <div className="mb-5 flex h-14 w-14 items-center justify-center rounded-2xl bg-primary text-primary-foreground shadow-lg shadow-primary/20">
        <Landmark className="h-7 w-7" />
      </div>
      <h1 className="mb-2 text-2xl font-semibold text-foreground">
        Olá! Sou o copiloto de Data-Ops da Remessa.
      </h1>
      <p className="mb-8 text-muted-foreground">
        Pergunte sobre cargas, linhagem, qualidade e custos da plataforma. Eu roteio entre os agentes de
        operações e devolvo uma resposta única, com citações.
      </p>

      <div className="grid w-full gap-2.5 sm:grid-cols-2">
        {SUGGESTIONS.map((s) => (
          <button
            key={s.text}
            onClick={() => onPick(s.text)}
            className="group flex items-start gap-2.5 rounded-xl border border-border bg-card p-3 text-left text-sm transition-colors hover:border-primary/40 hover:bg-accent/40"
          >
            <s.icon className="mt-0.5 h-4 w-4 shrink-0 text-primary" />
            <span className="text-card-foreground">{s.text}</span>
          </button>
        ))}
      </div>

      <div className="mt-8 flex items-center gap-1.5 text-xs text-muted-foreground">
        <Sparkles className="h-3.5 w-3.5" />
        Dica: experimente a primeira pergunta — é o roteiro da demo.
      </div>
    </div>
  );
}
