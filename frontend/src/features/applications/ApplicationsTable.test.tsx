import { render, screen, fireEvent } from '@testing-library/react'
import { Provider } from 'react-redux'
import { makeStore } from '@/store'
import { ApplicationsTable } from './ApplicationsTable'
import type { AppRow } from '@/lib/types'

const row = (o: Partial<AppRow>): AppRow => ({
  id: '1', orchestratorId: 'o1', company: 'Acme', role: 'Backend Engineer', status: 'INTERVIEW', interviewRound: 2, interviewType: 'technical',
  jobUrl: null, externalJobId: null, applicationDate: null, lastActivityAt: '2026-12-01T00:00:00Z', nextAction: 'Reply', nextActionAt: null,
  recruiterName: 'Jane', recruiterEmail: null, sourceAccount: 'me@example.com', actionRequired: true, version: 3, ...o,
})

describe('ApplicationsTable', () => {
  it('renders rows (including closed statuses) and drives server-side sort', () => {
    const store = makeStore()
    const open = vi.fn()
    render(<Provider store={store}><ApplicationsTable loading={false} onOpen={open}
      rows={[row({}), row({ id: '2', company: 'Globex', status: 'REJECTED', interviewRound: null, interviewType: null })]} /></Provider>)
    expect(screen.getByText('Globex')).toBeInTheDocument()
    expect(screen.getByText('Rejected')).toBeInTheDocument()
    expect(screen.getByText('Round 2 · technical')).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: /^Company/ }))
    expect(store.getState().filters.sort).toEqual({ field: 'company', desc: false })
    fireEvent.click(screen.getAllByLabelText(/^View /)[0])
    expect(open).toHaveBeenCalledWith('1')
  })
})
