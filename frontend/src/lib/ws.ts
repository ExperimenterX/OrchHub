import type { ApolloClient } from '@apollo/client'
import type { AppDispatch } from '@/store'
import { wsActions } from '@/store/wsSlice'

/**
 * Which active queries a server event invalidates (targeted refetch by operation name; the event itself
 * carries no data). Topics are those the gateway emits (docs/events.md).
 */
export function queriesForTopic(topic: string): string[] {
  if (topic.startsWith('application.')) return ['Applications', 'ApplicationSummary', 'Application', 'Tasks', 'ReviewItems']
  if (topic.startsWith('task.')) return ['Tasks', 'Application', 'Applications', 'ApplicationSummary']
  if (topic.startsWith('review.')) return ['ReviewItems', 'ApplicationSummary', 'Applications']
  if (topic === 'sync.completed') return ['Orchestrator', 'Orchestrators', 'Applications', 'ApplicationSummary', 'Integrations']
  if (topic.startsWith('sync.') || topic.startsWith('processing.')) return ['Orchestrator', 'Orchestrators']
  if (topic.startsWith('orchestrator.')) return ['Orchestrator', 'Orchestrators', 'Integrations']
  return []
}

export const ALL_QUERIES = [
  'Applications', 'ApplicationSummary', 'Application', 'Tasks', 'ReviewItems', 'Orchestrator', 'Orchestrators', 'Integrations',
]

interface Options {
  client: Pick<ApolloClient<unknown>, 'refetchQueries'>
  dispatch: AppDispatch
  url?: string
  WebSocketImpl?: typeof WebSocket
  debounceMs?: number
  maxBackoffMs?: number
}

/**
 * Authenticated (cookie) WebSocket with exponential-backoff reconnect, replay of missed events via
 * `?since=<lastEventId>`, duplicate suppression by event id and debounced targeted cache invalidation.
 */
export class RealtimeClient {
  private ws?: WebSocket
  private lastId = 0
  private pending = new Set<string>()
  private timer?: ReturnType<typeof setTimeout>
  private retry?: ReturnType<typeof setTimeout>
  private stopped = false
  private attempts = 0
  private opts: Required<Omit<Options, 'client' | 'dispatch'>> & Pick<Options, 'client' | 'dispatch'>

  constructor(o: Options) {
    this.opts = {
      url: o.url ?? `${location.protocol === 'https:' ? 'wss' : 'ws'}://${location.host}/ws`,
      WebSocketImpl: o.WebSocketImpl ?? WebSocket,
      debounceMs: o.debounceMs ?? 400,
      maxBackoffMs: o.maxBackoffMs ?? 30000,
      client: o.client,
      dispatch: o.dispatch,
    }
  }

  start() { this.stopped = false; this.connect() }

  stop() {
    this.stopped = true
    clearTimeout(this.retry); clearTimeout(this.timer)
    this.ws?.close()
    this.opts.dispatch(wsActions.status('closed'))
  }

  private connect() {
    const { WebSocketImpl, url, dispatch } = this.opts
    dispatch(wsActions.status(this.attempts === 0 ? 'connecting' : 'reconnecting'))
    const ws = new WebSocketImpl(this.lastId > 0 ? `${url}?since=${this.lastId}` : url)
    this.ws = ws
    ws.onopen = () => {
      this.attempts = 0
      dispatch(wsActions.status('open'))
      // after any gap the safest thing is to refresh what is on screen; replay then fills in
      if (this.lastId > 0) this.invalidate(ALL_QUERIES)
    }
    ws.onmessage = (e) => this.onMessage(String(e.data))
    ws.onclose = () => {
      if (this.stopped) return
      this.attempts += 1
      dispatch(wsActions.attempt())
      dispatch(wsActions.status('reconnecting'))
      const delay = Math.min(this.opts.maxBackoffMs, 500 * 2 ** Math.min(this.attempts, 8)) * (0.75 + Math.random() * 0.5)
      this.retry = setTimeout(() => this.connect(), delay)
    }
    ws.onerror = () => ws.close()
  }

  private onMessage(raw: string) {
    let m: { type: string; id?: number; topic?: string }
    try { m = JSON.parse(raw) } catch { return }
    if (m.type === 'hello') { if (this.lastId === 0 && m.id) this.lastId = m.id; return }
    if (m.type === 'resync') { this.invalidate(ALL_QUERIES); return }
    if (m.type !== 'event' || m.id === undefined || !m.topic) return
    if (m.id <= this.lastId) return // duplicate
    this.lastId = m.id
    this.opts.dispatch(wsActions.event(m.id))
    this.invalidate(queriesForTopic(m.topic))
  }

  private invalidate(names: string[]) {
    names.forEach((n) => this.pending.add(n))
    clearTimeout(this.timer)
    this.timer = setTimeout(() => {
      const include = [...this.pending]
      this.pending.clear()
      if (include.length) void this.opts.client.refetchQueries({ include })
    }, this.opts.debounceMs)
  }
}
