import { render, screen } from '@testing-library/react'
import { StatusBadge } from './StatusBadge'
import { STATUSES, STATUS_LABEL } from '@/lib/status'

describe('StatusBadge', () => {
  it.each(STATUSES)('renders %s', (s) => {
    render(<StatusBadge status={s} />)
    expect(screen.getByText(STATUS_LABEL[s])).toBeInTheDocument()
  })
  it('has all nine statuses', () => expect(STATUSES).toHaveLength(9))
  it('shows interview round and type separately from the status', () => {
    render(<StatusBadge status="INTERVIEW" round={2} type="technical" />)
    expect(screen.getByText('Interview')).toBeInTheDocument()
    expect(screen.getByText('Round 2 · technical')).toBeInTheDocument()
  })
})
