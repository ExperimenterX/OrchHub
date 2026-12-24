import { render, screen } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { ExecutionProgress, failureHint, stagesOf } from './ExecutionProgress'
import type { Execution } from '@/lib/types'

const ex = (o: Partial<Execution> = {}): Execution => ({
  id: 'e1', kind: 'backfill', status: 'running', discovered: 10, processed: 4, relevant: 4, applicationsCreated: 2, applicationsUpdated: 1,
  duplicatesSkipped: 0, failed: 0, error: null, correlationId: 'c', createdAt: '', startedAt: null, finishedAt: null, ...o,
})

describe('ExecutionProgress', () => {
  it('shows percentage, stages and counters', () => {
    render(<ExecutionProgress ex={ex()} />)
    expect(screen.getByRole('progressbar')).toHaveAttribute('aria-valuenow', '40')
    expect(screen.getByText('4 of 10')).toBeInTheDocument()
    expect(screen.getByText('2 created, 1 updated')).toBeInTheDocument()
  })
  it('explains partial failures in plain language and links to the review queue', () => {
    render(<ExecutionProgress ex={ex({ status: 'completed', failed: 2, processed: 8 })} reviewHref="/o/1/review" />)
    expect(screen.getByRole('status')).toHaveTextContent('2 emails could not be processed')
    expect(screen.getByRole('status')).toHaveTextContent('Run Sync now to retry them')
    expect(screen.getByRole('link', { name: 'review queue' })).toHaveAttribute('href', '/o/1/review')
  })
  it('derives stage states from the counters', () => {
    expect(stagesOf(ex({ status: 'completed' }))).toEqual({ find: 'done', analyse: 'done', save: 'done' })
    expect(stagesOf(ex({ discovered: 0, processed: 0, applicationsCreated: 0, applicationsUpdated: 0 })).analyse).toBe('pending')
  })
  it('maps failure causes to actionable hints', () => {
    expect(failureHint('invalid_grant: token revoked')).toMatch(/Reconnect Gmail/)
    expect(failureHint('Execution stalled: no progress for 30 minutes')).toMatch(/not duplicated/)
    expect(failureHint(null)).toMatch(/Try again/)
  })
})
