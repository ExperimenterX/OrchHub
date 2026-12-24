import { RealtimeClient, queriesForTopic } from './ws'
import { makeStore } from '@/store'

class FakeWS {
  static instances: FakeWS[] = []
  onopen?: () => void; onmessage?: (e: { data: string }) => void; onclose?: () => void; onerror?: () => void
  closed = false
  constructor(public url: string) { FakeWS.instances.push(this) }
  close() { this.closed = true; this.onclose?.() }
  open() { this.onopen?.() }
  send(m: unknown) { this.onmessage?.({ data: JSON.stringify(m) }) }
}

function setup() {
  vi.useFakeTimers()
  FakeWS.instances = []
  const store = makeStore()
  const refetchQueries = vi.fn().mockResolvedValue([])
  const rt = new RealtimeClient({ client: { refetchQueries } as never, dispatch: store.dispatch, url: 'ws://x/ws', WebSocketImpl: FakeWS as never, debounceMs: 100, maxBackoffMs: 1000 })
  return { store, refetchQueries, rt }
}
afterEach(() => vi.useRealTimers())

describe('RealtimeClient', () => {
  it('maps topics to targeted refetches', () => {
    expect(queriesForTopic('application.updated')).toContain('Applications')
    expect(queriesForTopic('sync.progress')).toEqual(['Orchestrator', 'Orchestrators'])
    expect(queriesForTopic('sync.completed')).toContain('Applications')
    expect(queriesForTopic('task.updated')).toContain('Tasks')
    expect(queriesForTopic('review.created')).toContain('ReviewItems')
    expect(queriesForTopic('orchestrator.updated')).toContain('Orchestrators')
    expect(queriesForTopic('nope')).toEqual([])
  })

  it('debounces bursts of events into a single refetch', () => {
    const { rt, refetchQueries, store } = setup()
    rt.start()
    const ws = FakeWS.instances[0]
    ws.open()
    expect(store.getState().ws.status).toBe('open')
    ws.send({ type: 'hello', id: 5 })
    for (let id = 6; id < 16; id++) ws.send({ type: 'event', id, topic: 'sync.progress' })
    vi.advanceTimersByTime(150)
    expect(refetchQueries).toHaveBeenCalledTimes(1)
    expect(refetchQueries).toHaveBeenCalledWith({ include: ['Orchestrator', 'Orchestrators'] })
    expect(store.getState().ws.lastEventId).toBe(15)
  })

  it('ignores duplicate / replayed events', () => {
    const { rt, refetchQueries } = setup()
    rt.start()
    const ws = FakeWS.instances[0]
    ws.open()
    ws.send({ type: 'event', id: 10, topic: 'application.created' })
    vi.advanceTimersByTime(150)
    refetchQueries.mockClear()
    ws.send({ type: 'event', id: 10, topic: 'application.created' })
    ws.send({ type: 'event', id: 9, topic: 'application.created' })
    vi.advanceTimersByTime(150)
    expect(refetchQueries).not.toHaveBeenCalled()
  })

  it('reconnects with backoff and asks the server to replay from the last event id', () => {
    const { rt, refetchQueries, store } = setup()
    rt.start()
    const first = FakeWS.instances[0]
    first.open()
    first.send({ type: 'event', id: 42, topic: 'task.created' })
    vi.advanceTimersByTime(150)
    refetchQueries.mockClear()

    first.onclose?.() // connection lost
    expect(store.getState().ws.status).toBe('reconnecting')
    expect(FakeWS.instances).toHaveLength(1)
    vi.advanceTimersByTime(2000)
    expect(FakeWS.instances).toHaveLength(2)
    expect(FakeWS.instances[1].url).toBe('ws://x/ws?since=42')
    FakeWS.instances[1].open()
    vi.advanceTimersByTime(150)
    // after a gap everything on screen is refreshed
    expect(refetchQueries).toHaveBeenCalledTimes(1)
    expect(store.getState().ws.status).toBe('open')
  })

  it('refetches everything on server-side resync and stops cleanly', () => {
    const { rt, refetchQueries, store } = setup()
    rt.start()
    const ws = FakeWS.instances[0]
    ws.open()
    ws.send({ type: 'resync' })
    vi.advanceTimersByTime(150)
    expect(refetchQueries.mock.calls[0][0].include.length).toBeGreaterThan(4)
    rt.stop()
    vi.advanceTimersByTime(60000)
    expect(FakeWS.instances).toHaveLength(1) // no reconnect after stop
    expect(store.getState().ws.status).toBe('closed')
  })
})
