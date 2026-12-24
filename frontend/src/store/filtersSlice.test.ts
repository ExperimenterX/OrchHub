import reducer, { clearFilters, initialFilters, setFilter, setPage, setPageSize, setSort, toggleStatus, toVariables, activeFilterCount } from './filtersSlice'

describe('filters', () => {
  it('resets to page 1 whenever a filter changes', () => {
    let s = reducer(initialFilters, setPage(7))
    expect(s.page).toBe(7)
    s = reducer(s, setFilter({ key: 'search', value: 'acme' }))
    expect(s.page).toBe(1)
    s = reducer(reducer(s, setPage(4)), toggleStatus('OFFER'))
    expect(s.page).toBe(1)
    s = reducer(reducer(s, setPage(4)), setPageSize(50))
    expect(s.page).toBe(1)
  })

  it('supports multiple status selections and toggling off', () => {
    let s = reducer(initialFilters, toggleStatus('OFFER'))
    s = reducer(s, toggleStatus('INTERVIEW'))
    expect(s.statuses).toEqual(['OFFER', 'INTERVIEW'])
    expect(reducer(s, toggleStatus('OFFER')).statuses).toEqual(['INTERVIEW'])
  })

  it('hide-closed is sent as a server flag (never deletes)', () => {
    const v = toVariables(reducer(initialFilters, setFilter({ key: 'hideClosed', value: true })))
    expect(v.filter?.hideClosed).toBe(true)
  })

  it('builds server variables: sort, paging and date ranges', () => {
    let s = reducer(initialFilters, setFilter({ key: 'appliedFrom', value: '2026-01-02' }))
    s = reducer(s, setFilter({ key: 'upcomingDeadline', value: true }))
    s = reducer(s, setSort('next_action'))
    const v = toVariables(s)
    expect(v.filter).toMatchObject({ appliedFrom: '2026-01-02T00:00:00Z', upcomingDeadlineDays: 7 })
    expect(v.sort).toEqual({ field: 'next_action', desc: true })
    expect(v.page).toBe(1)
    expect(toVariables(initialFilters).filter).toBeNull()
  })

  it('clicking the active sort column flips direction', () => {
    let s = reducer(initialFilters, setSort('company'))
    expect(s.sort).toEqual({ field: 'company', desc: false })
    s = reducer(s, setSort('company'))
    expect(s.sort.desc).toBe(true)
  })

  it('clear keeps sort and page size but drops filters', () => {
    let s = reducer(initialFilters, setPageSize(100))
    s = reducer(s, setFilter({ key: 'company', value: 'x' }))
    s = reducer(s, clearFilters())
    expect(s.company).toBe('')
    expect(s.pageSize).toBe(100)
    expect(activeFilterCount(s)).toBe(0)
  })
})
