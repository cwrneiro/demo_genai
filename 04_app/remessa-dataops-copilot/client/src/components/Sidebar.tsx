import { Plus, MessageSquare, Trash2, Landmark, PanelLeftClose } from 'lucide-react';
import {
  Button,
  AlertDialog,
  AlertDialogTrigger,
  AlertDialogContent,
  AlertDialogHeader,
  AlertDialogFooter,
  AlertDialogTitle,
  AlertDialogDescription,
  AlertDialogCancel,
  AlertDialogAction,
} from '@databricks/appkit-ui/react';
import type { Chat, Me } from '../lib/types';

/** Conversation-history rail. */
export function Sidebar({
  chats,
  activeChatId,
  me,
  onNewChat,
  onSelect,
  onDelete,
  onCollapse,
}: {
  chats: Chat[];
  activeChatId: string | null;
  me: Me | null;
  onNewChat: () => void;
  onSelect: (id: string) => void;
  onDelete: (id: string) => void;
  onCollapse: () => void;
}) {
  return (
    <aside className="flex h-full w-full flex-col border-r border-sidebar-border bg-sidebar text-sidebar-foreground">
      <div className="flex items-center gap-2 px-4 py-4">
        <div className="flex h-9 w-9 items-center justify-center rounded-xl bg-primary text-primary-foreground">
          <Landmark className="h-5 w-5" />
        </div>
        <div className="min-w-0 flex-1 leading-tight">
          <div className="text-sm font-semibold">Remessa AI</div>
          <div className="text-[11px] text-muted-foreground">Copiloto de Data-Ops</div>
        </div>
        <button
          type="button"
          onClick={onCollapse}
          title="Esconder barra lateral"
          aria-label="Esconder barra lateral"
          className="flex h-7 w-7 shrink-0 items-center justify-center rounded-lg text-muted-foreground transition-colors hover:bg-sidebar-accent/50 hover:text-foreground"
        >
          <PanelLeftClose className="h-4 w-4" />
        </button>
      </div>

      <div className="px-3 pb-2">
        <Button onClick={onNewChat} className="w-full justify-start gap-2 rounded-xl">
          <Plus className="h-4 w-4" />
          Nova conversa
        </Button>
      </div>

      <div className="flex-1 overflow-y-auto px-2">
        <div className="space-y-0.5 py-1">
          {chats.length === 0 && (
            <p className="px-3 py-6 text-center text-xs text-muted-foreground">
              Nenhuma conversa ainda. Faça a primeira pergunta.
            </p>
          )}
          {chats.map((chat) => {
            const active = chat.id === activeChatId;
            return (
              <div
                key={chat.id}
                className={`group relative rounded-lg text-sm transition-colors ${
                  active ? 'bg-sidebar-accent text-sidebar-accent-foreground' : 'hover:bg-sidebar-accent/50'
                }`}
              >
                <button
                  className="flex w-full min-w-0 items-center gap-2 px-2.5 py-2 text-left"
                  onClick={() => onSelect(chat.id)}
                >
                  <MessageSquare className="h-4 w-4 shrink-0 text-muted-foreground" />
                  <span className="min-w-0 flex-1 truncate">{chat.title}</span>
                </button>

                <AlertDialog>
                  <AlertDialogTrigger asChild>
                    <button
                      type="button"
                      title="Excluir conversa"
                      aria-label="Excluir conversa"
                      className="absolute right-1.5 top-1/2 flex h-6 w-6 -translate-y-1/2 items-center justify-center rounded-md bg-sidebar text-muted-foreground opacity-0 shadow-sm ring-1 ring-sidebar-border transition hover:text-destructive focus-visible:opacity-100 group-hover:opacity-100"
                    >
                      <Trash2 className="h-3.5 w-3.5" />
                    </button>
                  </AlertDialogTrigger>
                  <AlertDialogContent>
                    <AlertDialogHeader>
                      <AlertDialogTitle>Excluir conversa?</AlertDialogTitle>
                      <AlertDialogDescription>
                        “{chat.title}” será removida permanentemente. Esta ação não pode ser desfeita.
                      </AlertDialogDescription>
                    </AlertDialogHeader>
                    <AlertDialogFooter>
                      <AlertDialogCancel>Cancelar</AlertDialogCancel>
                      <AlertDialogAction
                        onClick={() => onDelete(chat.id)}
                        className="bg-destructive text-destructive-foreground hover:bg-destructive/90"
                      >
                        Excluir
                      </AlertDialogAction>
                    </AlertDialogFooter>
                  </AlertDialogContent>
                </AlertDialog>
              </div>
            );
          })}
        </div>
      </div>

      <div className="border-t border-sidebar-border px-4 py-3 text-[11px] text-muted-foreground">
        {me ? (
          <div className="flex items-center justify-between">
            <span className="truncate" title={me.email}>
              {me.email}
            </span>
            {me.mock && (
              <span className="ml-2 rounded-full bg-warning/20 px-2 py-0.5 text-[10px] font-medium text-warning-foreground">
                MOCK
              </span>
            )}
          </div>
        ) : (
          <span>Carregando…</span>
        )}
      </div>
    </aside>
  );
}
