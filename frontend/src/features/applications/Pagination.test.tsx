import { render, screen, fireEvent } from '@testing-library/react'
import { Pagination } from './Pagination'
import { syncPercent } from '@/lib/routing'
import { fmtRelative } from '@/lib/format'

describe('Pagination', () => {
  const base = { pageSize: 25, onPage: vi.fn(), onPageSize: vi.fn() }
  it('shows range and navigates', () => {
    const onPage = vi.fn()
    render(<Pagination {...base} onPage={onPage} page={2} total={120} totalPages={5} />)
    expect(screen.getByText('Showing 26–50 of 120')).toBeInTheDocument()
    fireEvent.click(screen.getByLabelText('Next page'))
    fireEvent.click(screen.getByLabelText('Previous page'))
    expect(onPage).toHaveBeenNthCalledWith(1, 3)
    expect(onPage).toHaveBeenNthCalledWith(2, 1)
  })
  it('disables prev on first and next on last page', () => {
    const { rerender } = render(<Pagination {...base} page={1} total={10} totalPages={1} />)
    expect(screen.getByLabelText('Previous page')).toBeDisabled()
    expect(screen.getByLabelText('Next page')).toBeDisabled()
    rerender(<Pagination {...base} page={5} total={120} totalPages={5} />)
    expect(screen.getByLabelText('Next page')).toBeDisabled()
  })
  it('changes page size', () => {
    const onPageSize = vi.fn()
    render(<Pagination {...base} onPageSize={onPageSize} page={1} total={500} totalPages={20} />)
    fireEvent.change(screen.getByLabelText('Rows per page'), { target: { value: '100' } })
    expect(onPageSize).toHaveBeenCalledWith(100)
  })
})

describe('helpers', () => {
  it('computes sync progress', () => {
    const e = { discovered: 0, processed: 0, failed: 0, duplicatesSkipped: 0, status: 'running' }
    expect(syncPercent(e)).toBeNull()
    expect(syncPercent({ ...e, discovered: 10, processed: 4, failed: 1 })).toBe(50)
    expect(syncPercent({ ...e, discovered: 10, processed: 4, failed: 1, status: 'completed' })).toBe(100)
  })
  it('formats relative time', () => {
    const now = Date.UTC(2026, 11, 9, 12)
    expect(fmtRelative('2026-12-09T09:00:00Z', now)).toBe('3h ago')
    expect(fmtRelative(null)).toBe('never')
  })
})
