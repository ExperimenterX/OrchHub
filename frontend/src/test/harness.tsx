import type { ReactNode } from 'react'
import { MockedProvider, type MockedResponse } from '@apollo/client/testing'
import { Provider } from 'react-redux'
import { MemoryRouter } from 'react-router-dom'
import { makeStore } from '@/store'
import { OrchestratorProvider } from '@/features/orchestrator/OrchestratorLayout'
import type { Orchestrator } from '@/lib/types'

export const execution = (over: Record<string, unknown> = {}) => ({
  id: 'e1', kind: 'initial', status: 'running', discovered: 0, processed: 0, relevant: 0, applicationsCreated: 0, applicationsUpdated: 0,
  duplicatesSkipped: 0, failed: 0, error: null, correlationId: 'c1', createdAt: '2026-12-01T00:00:00Z', startedAt: null, finishedAt: null, ...over,
})

export const orch = (over: Partial<Orchestrator> = {}): Orchestrator => ({
  id: 'o1', templateId: 'job-application-tracking', name: 'Job Application Tracking', status: 'READY', onboardingComplete: false,
  account: { id: 'a1', provider: 'gmail', email: 'me@example.com', status: 'active', scopes: [], readOnly: true, needsReauth: false, lastSyncedAt: null, createdAt: '2026-12-01T00:00:00Z' },
  historyWindow: 'LAST_24_HOURS', health: 'unknown', lastError: null, lastSuccessAt: null,
  schedule: { enabled: false, intervalMinutes: 15, nextRunAt: null, lastRunAt: null }, latestExecution: null, createdAt: '2026-12-01T00:00:00Z', ...over,
})

export function Harness({ mocks = [], orchestrator, children, route = '/' }: { mocks?: MockedResponse[]; orchestrator?: Orchestrator; children: ReactNode; route?: string }) {
  const body = orchestrator ? <OrchestratorProvider value={orchestrator}>{children}</OrchestratorProvider> : children
  return (
    <Provider store={makeStore()}>
      <MockedProvider mocks={mocks} addTypename={false}>
        <MemoryRouter initialEntries={[route]}>{body}</MemoryRouter>
      </MockedProvider>
    </Provider>
  )
}
