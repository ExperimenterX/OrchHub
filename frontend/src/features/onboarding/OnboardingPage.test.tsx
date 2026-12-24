import { render, screen, fireEvent, waitFor } from '@testing-library/react'
import OnboardingPage from './OnboardingPage'
import { Harness, orch, execution } from '@/test/harness'
import { START_TRACKING, CONFIGURE_IMPORT } from '@/lib/queries'

beforeEach(() => {
  vi.stubGlobal('fetch', vi.fn().mockResolvedValue({ ok: true, json: async () => ({ devAuth: false, gmailProvider: 'google' }) }))
})
afterEach(() => vi.unstubAllGlobals())

describe('OnboardingPage', () => {
  it('explains read-only access and links to the Gmail consent flow', () => {
    render(<Harness orchestrator={orch({ status: 'AWAITING_INTEGRATION', account: null, historyWindow: null })}><OnboardingPage /></Harness>)
    expect(screen.getByText(/gmail\.readonly/)).toBeInTheDocument()
    expect(screen.getByRole('link', { name: /Connect Gmail/ })).toHaveAttribute('href', '/auth/gmail/start?orchestrator=o1')
  })

  it('defaults history to the last 24 hours and offers all four choices', () => {
    render(<Harness orchestrator={orch({ status: 'AWAITING_CONFIGURATION', historyWindow: null })}><OnboardingPage /></Harness>)
    expect(screen.getAllByRole('radio')).toHaveLength(4)
    expect(screen.getByRole('radio', { name: /Last 24 hours/ })).toBeChecked()
    expect(screen.getByRole('radio', { name: /Last 7 days/ })).not.toBeChecked()
    expect(screen.getByRole('radio', { name: /Start tracking from now/ })).toBeInTheDocument()
  })

  it('submits the chosen window', async () => {
    const result = vi.fn(() => ({ data: { configureHistoricalImport: orch({ status: 'READY', historyWindow: 'LAST_7_DAYS' }) } }))
    const mocks = [{ request: { query: CONFIGURE_IMPORT, variables: { orchestratorId: 'o1', accountId: 'a1', window: 'LAST_7_DAYS' } }, result }]
    render(<Harness mocks={mocks} orchestrator={orch({ status: 'AWAITING_CONFIGURATION', historyWindow: null })}><OnboardingPage /></Harness>)
    fireEvent.click(screen.getByRole('radio', { name: /Last 7 days/ }))
    fireEvent.click(screen.getByRole('button', { name: 'Continue' }))
    await waitFor(() => expect(result).toHaveBeenCalled())
  })

  it('does not start tracking until the user confirms', async () => {
    const result = vi.fn(() => ({ data: { startTracking: execution({ status: 'queued' }) } }))
    const mocks = [{ request: { query: START_TRACKING, variables: { orchestratorId: 'o1' } }, result }]
    render(<Harness mocks={mocks} orchestrator={orch({ status: 'READY' })}><OnboardingPage /></Harness>)
    expect(screen.getByText('Ready to start tracking')).toBeInTheDocument()
    expect(screen.getByText('Last 24 hours')).toBeInTheDocument()
    await new Promise((r) => setTimeout(r, 50))
    expect(result).not.toHaveBeenCalled()
    fireEvent.click(screen.getByRole('button', { name: /Confirm and start tracking/ }))
    await waitFor(() => expect(result).toHaveBeenCalledTimes(1))
    await screen.findByText('Importing your email')
  })

  it('shows import progress without placeholder application rows', () => {
    render(<Harness orchestrator={orch({ status: 'ACTIVE', onboardingComplete: true, latestExecution: execution({ discovered: 10, processed: 5 }) })}><OnboardingPage /></Harness>)
    expect(screen.getByText('Importing your email')).toBeInTheDocument()
    expect(screen.getByRole('progressbar')).toHaveAttribute('aria-valuenow', '50')
    expect(screen.getByText(/0 created, 0 updated/)).toBeInTheDocument()
    expect(screen.queryByRole('table')).not.toBeInTheDocument()
  })

  it('offers reconnect when authorization was revoked', () => {
    render(<Harness orchestrator={orch({ status: 'NEEDS_REAUTH' })}><OnboardingPage /></Harness>)
    expect(screen.getByRole('alert')).toHaveTextContent(/expired or was revoked/)
  })
})
