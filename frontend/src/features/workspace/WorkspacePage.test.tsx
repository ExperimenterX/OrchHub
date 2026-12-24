import { render, screen, fireEvent, waitFor } from '@testing-library/react'
import WorkspacePage from './WorkspacePage'
import { Harness, orch } from '@/test/harness'
import { ACTIVATE, ORCHESTRATORS, TEMPLATES } from '@/lib/queries'

const tpl = (id: string, name: string, availability: string, icon: string) => ({ id, name, description: `${name} desc`, availability, icon, requiredIntegrations: [], requiredPermissions: [] })
const templates = [
  tpl('job-application-tracking', 'Job Application Tracking', 'AVAILABLE', 'briefcase'),
  tpl('customer-communication', 'Customer Communication', 'COMING_SOON', 'users'),
  tpl('medical-bills', 'Medical Bills', 'COMING_SOON', 'heart-pulse'),
  tpl('financial-bills', 'Financial Bills', 'COMING_SOON', 'receipt'),
]
const base = [
  { request: { query: TEMPLATES }, result: { data: { orchestratorTemplates: templates } } },
  { request: { query: ORCHESTRATORS }, result: { data: { orchestrators: [] } } },
]

describe('WorkspacePage', () => {
  it('shows four cards, only Job Application Tracking enabled', async () => {
    render(<Harness mocks={base}><WorkspacePage /></Harness>)
    await screen.findByText('Job Application Tracking')
    expect(screen.getAllByRole('listitem')).toHaveLength(4)
    expect(screen.getAllByText('Coming soon').length).toBeGreaterThanOrEqual(3)
    const disabled = screen.getAllByRole('button', { name: 'Coming soon' })
    expect(disabled).toHaveLength(3)
    disabled.forEach((b) => expect(b).toBeDisabled())
    expect(screen.getByRole('button', { name: 'Get started' })).toBeEnabled()
  })

  it('activates once with the template id (idempotent call, double click safe)', async () => {
    const result = vi.fn(() => ({ data: { activateOrchestrator: orch({ status: 'INITIALIZING' }) } }))
    const mocks = [...base, { request: { query: ACTIVATE, variables: { templateId: 'job-application-tracking' } }, result }, ...base.slice(1)]
    render(<Harness mocks={mocks}><WorkspacePage /></Harness>)
    const btn = await screen.findByRole('button', { name: 'Get started' })
    fireEvent.click(btn)
    fireEvent.click(btn)
    await waitFor(() => expect(result).toHaveBeenCalledTimes(1))
  })
})
