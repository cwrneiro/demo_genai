import { useCallback, useEffect, useRef, useState } from 'react';
import { PanelLeftOpen } from 'lucide-react';
import { Spinner, ResizablePanelGroup, ResizablePanel, ResizableHandle } from '@databricks/appkit-ui/react';
import type { ImperativePanelHandle } from 'react-resizable-panels';
import { api, streamChat, subscribeChat } from './lib/api';
import type { Chat, ChatMessage, Citation, MessagePart, Me } from './lib/types';
import { foldPart } from './lib/types';
import { Sidebar } from './components/Sidebar';
import { Message } from './components/Message';
import { Composer } from './components/Composer';
import { Welcome } from './components/Welcome';
import { MessageParts } from './components/MessageParts';

interface Draft {
  parts: MessagePart[];
  citations: Citation[];
  status: string;
}

const EMPTY_DRAFT: Draft = { parts: [], citations: [], status: '' };

export default function App() {
  const [me, setMe] = useState<Me | null>(null);
  const [chats, setChats] = useState<Chat[]>([]);
  const [activeChatId, setActiveChatId] = useState<string | null>(null);
  const [messages, setMessages] = useState<ChatMessage[]>([]);
  const [busy, setBusy] = useState(false);
  const [draft, setDraft] = useState<Draft>(EMPTY_DRAFT);

  const abortRef = useRef<AbortController | null>(null);
  const scrollRef = useRef<HTMLDivElement>(null);
  const sidebarRef = useRef<ImperativePanelHandle>(null);
  const [sidebarCollapsed, setSidebarCollapsed] = useState(false);

  const refreshChats = useCallback(async () => {
    try {
      setChats(await api.listChats());
    } catch {
      /* ignore */
    }
  }, []);

  useEffect(() => {
    api.me().then(setMe).catch(() => setMe({ email: 'desconhecido', mock: true }));
    api.listChats().then(setChats).catch(() => undefined);
  }, []);

  // Keep the transcript pinned to the latest content while streaming.
  useEffect(() => {
    scrollRef.current?.scrollTo({ top: scrollRef.current.scrollHeight, behavior: 'smooth' });
  }, [messages, draft]);

  const newChat = useCallback(() => {
    abortRef.current?.abort();
    setActiveChatId(null);
    setMessages([]);
    setDraft(EMPTY_DRAFT);
    setBusy(false);
  }, []);

  // If a chat has an in-flight turn (started in another tab, or before a reload),
  // re-attach to its live stream: replay the answer-so-far and follow the rest
  // live, then reconcile from the store. No-op (HTTP 204) when nothing's running.
  const attachLiveTurn = useCallback(
    async (id: string) => {
      const controller = new AbortController();
      abortRef.current = controller;

      const parts: MessagePart[] = [];
      const citations: Citation[] = [];
      let started = false;

      const begin = () => {
        if (started) return;
        started = true;
        setBusy(true);
        // The persisted partial assistant row is superseded by the live draft
        // we're rebuilding — drop a trailing assistant message so it isn't shown
        // twice (the final reconcile below restores the authoritative version).
        setMessages((prev) => {
          const last = prev[prev.length - 1];
          return last && last.role === 'assistant' ? prev.slice(0, -1) : prev;
        });
      };

      try {
        const wasActive = await subscribeChat(
          id,
          (event) => {
            switch (event.type) {
              case 'status':
                begin();
                setDraft((d) => ({ ...d, status: event.text }));
                break;
              case 'tool':
                begin();
                foldPart(parts, event);
                setDraft((d) => ({ ...d, parts: [...parts] }));
                break;
              case 'delta':
                begin();
                foldPart(parts, event);
                setDraft((d) => ({ ...d, parts: [...parts] }));
                break;
              case 'citation':
                begin();
                citations.push(event.citation);
                setDraft((d) => ({ ...d, citations: [...citations] }));
                break;
              case 'error': {
                begin();
                foldPart(parts, { type: 'delta', text: `\n\n⚠️ ${event.message}` });
                setDraft((d) => ({ ...d, parts: [...parts] }));
                break;
              }
              case 'meta':
              case 'title':
              case 'done':
                break;
            }
          },
          controller.signal,
        );
        if (wasActive && !controller.signal.aborted) {
          setMessages(await api.getMessages(id));
          void refreshChats();
        }
      } catch {
        /* aborted (switched chats / stopped) or transient — ignore */
      } finally {
        if (abortRef.current === controller) abortRef.current = null;
        if (started) {
          setDraft(EMPTY_DRAFT);
          setBusy(false);
        }
      }
    },
    [refreshChats],
  );

  const selectChat = useCallback(
    async (id: string) => {
      if (busy) return;
      abortRef.current?.abort();
      setActiveChatId(id);
      setDraft(EMPTY_DRAFT);
      try {
        setMessages(await api.getMessages(id));
      } catch {
        setMessages([]);
      }
      void attachLiveTurn(id);
    },
    [busy, attachLiveTurn],
  );

  const deleteChat = useCallback(
    async (id: string) => {
      await api.deleteChat(id).catch(() => undefined);
      if (id === activeChatId) newChat();
      void refreshChats();
    },
    [activeChatId, newChat, refreshChats],
  );

  const send = useCallback(
    async (text: string) => {
      if (busy) return;
      setBusy(true);
      setDraft(EMPTY_DRAFT);

      const userMsg: ChatMessage = {
        id: `tmp_${Date.now()}`,
        chatId: activeChatId ?? 'pending',
        role: 'user',
        content: text,
        createdAt: new Date().toISOString(),
      };
      setMessages((prev) => [...prev, userMsg]);

      const controller = new AbortController();
      abortRef.current = controller;

      // Local accumulators (state batching makes refs the reliable source).
      // `content` is the plain concatenated text (assistant message body);
      // `parts` is the ordered render model (text + tools interleaved).
      let content = '';
      const parts: MessagePart[] = [];
      const citations: Citation[] = [];
      let streamedChatId = activeChatId;

      try {
        await streamChat(
          { chatId: activeChatId ?? undefined, message: text },
          (event) => {
            switch (event.type) {
              case 'meta':
                streamedChatId = event.chatId;
                setActiveChatId(event.chatId);
                break;
              case 'status':
                setDraft((d) => ({ ...d, status: event.text }));
                break;
              case 'tool':
                foldPart(parts, event);
                setDraft((d) => ({ ...d, parts: [...parts] }));
                break;
              case 'delta':
                content += event.text;
                foldPart(parts, event);
                setDraft((d) => ({ ...d, parts: [...parts] }));
                break;
              case 'citation':
                citations.push(event.citation);
                setDraft((d) => ({ ...d, citations: [...citations] }));
                break;
              case 'error': {
                const text = `\n\n⚠️ ${event.message}`;
                content += text;
                foldPart(parts, { type: 'delta', text });
                setDraft((d) => ({ ...d, parts: [...parts] }));
                break;
              }
              case 'title':
              case 'done':
                break;
            }
          },
          controller.signal,
        );
      } catch (err) {
        if (!controller.signal.aborted) {
          const text = `\n\n⚠️ ${String(err)}`;
          content += text;
          foldPart(parts, { type: 'delta', text });
        }
      }

      // Commit the assistant turn into the transcript.
      if (content) {
        const assistantMsg: ChatMessage = {
          id: `tmp_a_${Date.now()}`,
          chatId: streamedChatId ?? 'pending',
          role: 'assistant',
          content,
          parts: parts.length ? parts : undefined,
          citations: citations.length ? citations : undefined,
          createdAt: new Date().toISOString(),
        };
        setMessages((prev) => [...prev, assistantMsg]);
      }
      setDraft(EMPTY_DRAFT);
      setBusy(false);
      abortRef.current = null;
      void refreshChats();
    },
    [busy, activeChatId, refreshChats],
  );

  const stop = useCallback(() => {
    abortRef.current?.abort();
    setBusy(false);
  }, []);

  const showWelcome = messages.length === 0 && !busy;

  return (
    <div className="h-screen w-screen overflow-hidden bg-background">
      <ResizablePanelGroup direction="horizontal" autoSaveId="remessa-layout">
        <ResizablePanel
          ref={sidebarRef}
          order={1}
          defaultSize={21}
          minSize={15}
          maxSize={32}
          collapsible
          collapsedSize={0}
          onCollapse={() => setSidebarCollapsed(true)}
          onExpand={() => setSidebarCollapsed(false)}
          className="min-w-0"
        >
          <Sidebar
            chats={chats}
            activeChatId={activeChatId}
            me={me}
            onNewChat={newChat}
            onSelect={(id) => void selectChat(id)}
            onDelete={(id) => void deleteChat(id)}
            onCollapse={() => sidebarRef.current?.collapse()}
          />
        </ResizablePanel>

        <ResizableHandle />

        <ResizablePanel order={2} className="relative min-w-0">
          {sidebarCollapsed && (
            <button
              type="button"
              onClick={() => sidebarRef.current?.expand()}
              title="Mostrar barra lateral"
              aria-label="Mostrar barra lateral"
              className="absolute left-2 top-2 z-20 flex h-8 w-8 items-center justify-center rounded-lg border border-border bg-card text-muted-foreground shadow-sm transition-colors hover:text-foreground"
            >
              <PanelLeftOpen className="h-4 w-4" />
            </button>
          )}

          <div className="flex h-full min-w-0 flex-col">
            <div ref={scrollRef} className="flex-1 overflow-y-auto">
              {showWelcome ? (
                <Welcome onPick={(t) => void send(t)} />
              ) : (
                <div className="mx-auto w-full max-w-4xl space-y-6 px-4 py-6">
                  {messages.map((m) => (
                    <Message key={m.id} message={m} />
                  ))}

                  {busy && (
                    <div className="flex gap-3">
                      <div className="flex h-8 w-8 shrink-0 items-center justify-center rounded-full bg-primary text-primary-foreground">
                        <Spinner className="h-4 w-4" />
                      </div>
                      <div className="min-w-0 max-w-[min(46rem,85%)]">
                        {draft.parts.length > 0 ? (
                          <MessageParts parts={draft.parts} />
                        ) : (
                          <div className="flex items-center gap-2 px-1 py-2 text-sm text-muted-foreground">
                            {draft.status || 'Pensando…'}
                          </div>
                        )}
                      </div>
                    </div>
                  )}
                </div>
              )}
            </div>

            <Composer onSend={(t) => void send(t)} onStop={stop} busy={busy} />
          </div>
        </ResizablePanel>
      </ResizablePanelGroup>
    </div>
  );
}
