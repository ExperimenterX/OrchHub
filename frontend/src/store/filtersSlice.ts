import { createSlice, type PayloadAction } from '@reduxjs/toolkit'
import { dayEnd, dayStart } from '@/lib/format'

// Client-side UI state only: the server executes every filter, sort and page.
export type SortField = 'company' | 'application_date' | 'last_activity' | 'status' | 'next_action'

export interface FiltersState {
  search: string
  statuses: string[]
  hideClosed: boolean
  actionRequired: boolean
  upcomingDeadline: boolean
  accountId: string
  company: string
  role: string
  recruiter: string
  appliedFrom: string
  appliedTo: string
  activityFrom: string
  activityTo: string
  sort: { field: SortField; desc: boolean }
  page: number
  pageSize: number
}

export const initialFilters: FiltersState = {
  search: '', statuses: [], hideClosed: false, actionRequired: false, upcomingDeadline: false, accountId: '',
  company: '', role: '', recruiter: '', appliedFrom: '', appliedTo: '', activityFrom: '', activityTo: '',
  sort: { field: 'last_activity', desc: true }, page: 1, pageSize: 25,
}

type FilterKeys = Exclude<keyof FiltersState, 'sort' | 'page' | 'pageSize'>

const slice = createSlice({
  name: 'filters',
  initialState: initialFilters,
  reducers: {
    // every filter change returns to page 1 so the user never lands on an out-of-range page
    setFilter<K extends FilterKeys>(s: FiltersState, a: PayloadAction<{ key: K; value: FiltersState[K] }>) {
      ;(s as unknown as Record<string, unknown>)[a.payload.key] = a.payload.value
      s.page = 1
    },
    toggleStatus(s, a: PayloadAction<string>) {
      s.statuses = s.statuses.includes(a.payload) ? s.statuses.filter((x) => x !== a.payload) : [...s.statuses, a.payload]
      s.page = 1
    },
    setSort(s, a: PayloadAction<SortField>) {
      s.sort = s.sort.field === a.payload ? { field: a.payload, desc: !s.sort.desc } : { field: a.payload, desc: a.payload !== 'company' }
      s.page = 1
    },
    setPage(s, a: PayloadAction<number>) { s.page = Math.max(1, a.payload) },
    setPageSize(s, a: PayloadAction<number>) { s.pageSize = a.payload; s.page = 1 },
    clearFilters(s) { return { ...initialFilters, sort: s.sort, pageSize: s.pageSize } },
  },
})

export const { setFilter, toggleStatus, setSort, setPage, setPageSize, clearFilters } = slice.actions
export default slice.reducer

export function activeFilterCount(f: FiltersState): number {
  return [f.search, f.statuses.length, f.hideClosed, f.actionRequired, f.upcomingDeadline, f.accountId, f.company, f.role,
    f.recruiter, f.appliedFrom, f.appliedTo, f.activityFrom, f.activityTo].filter(Boolean).length
}

/** Build GraphQL variables (without the orchestrator id). Filtering/sorting/paging all execute server-side. */
export function toVariables(f: FiltersState) {
  const filter: Record<string, unknown> = {}
  if (f.search.trim()) filter.search = f.search.trim()
  if (f.company.trim()) filter.company = f.company.trim()
  if (f.role.trim()) filter.role = f.role.trim()
  if (f.recruiter.trim()) filter.recruiter = f.recruiter.trim()
  if (f.statuses.length) filter.statuses = f.statuses
  if (f.hideClosed) filter.hideClosed = true
  if (f.actionRequired) filter.actionRequired = true
  if (f.upcomingDeadline) filter.upcomingDeadlineDays = 7
  if (f.accountId) filter.accountIds = [f.accountId]
  if (f.appliedFrom) filter.appliedFrom = dayStart(f.appliedFrom)
  if (f.appliedTo) filter.appliedTo = dayEnd(f.appliedTo)
  if (f.activityFrom) filter.lastActivityFrom = dayStart(f.activityFrom)
  if (f.activityTo) filter.lastActivityTo = dayEnd(f.activityTo)
  return {
    filter: Object.keys(filter).length ? filter : null,
    sort: { field: f.sort.field, desc: f.sort.desc },
    page: f.page,
    pageSize: f.pageSize,
  }
}
