import { useEffect, useState } from 'react'
import { Search, X } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Input, Label, Select } from '@/components/ui/input'
import { MultiSelect } from '@/components/ui/multiselect'
import { STATUSES, STATUS_LABEL } from '@/lib/status'
import { useAppDispatch, useAppSelector } from '@/store'
import { activeFilterCount, clearFilters, setFilter, toggleStatus } from '@/store/filtersSlice'
import type { Integration } from '@/lib/types'

function useDebouncedText(value: string, commit: (v: string) => void, ms = 350) {
  const [local, setLocal] = useState(value)
  useEffect(() => setLocal(value), [value])
  useEffect(() => {
    if (local === value) return
    const t = setTimeout(() => commit(local), ms)
    return () => clearTimeout(t)
  }, [local, value, commit, ms])
  return [local, setLocal] as const
}

export function FilterBar({ accounts }: { accounts: Integration[] }) {
  const f = useAppSelector((s) => s.filters)
  const dispatch = useAppDispatch()
  const [advanced, setAdvanced] = useState(false)
  const [search, setSearch] = useDebouncedText(f.search, (v) => dispatch(setFilter({ key: 'search', value: v })))
  const text = (key: 'company' | 'role' | 'recruiter') => ({
    value: f[key], onChange: (e: React.ChangeEvent<HTMLInputElement>) => dispatch(setFilter({ key, value: e.target.value })),
  })
  const date = (key: 'appliedFrom' | 'appliedTo' | 'activityFrom' | 'activityTo') => ({
    type: 'date', value: f[key], onChange: (e: React.ChangeEvent<HTMLInputElement>) => dispatch(setFilter({ key, value: e.target.value })),
  })
  const n = activeFilterCount(f)
  const check = (key: 'hideClosed' | 'actionRequired' | 'upcomingDeadline', label: string) => (
    <label className="flex items-center gap-1.5 text-sm">
      <input type="checkbox" checked={f[key]} onChange={(e) => dispatch(setFilter({ key, value: e.target.checked }))} />{label}
    </label>
  )
  return (
    <div className="space-y-3 rounded-xl border border-border bg-white p-3">
      <div className="flex flex-wrap items-center gap-3">
        <div className="relative w-64">
          <Search className="pointer-events-none absolute left-2.5 top-2.5 h-4 w-4 text-muted-foreground" />
          <Input aria-label="Search applications" className="pl-8" placeholder="Search company, role, recruiter" value={search} onChange={(e) => setSearch(e.target.value)} />
        </div>
        <MultiSelect label="Status" options={STATUSES.map((s) => ({ value: s, label: STATUS_LABEL[s] }))} value={f.statuses} onToggle={(s) => dispatch(toggleStatus(s))} />
        {check('hideClosed', 'Hide rejected / withdrawn / accepted')}
        {check('actionRequired', 'Action required')}
        {check('upcomingDeadline', 'Deadline in 7 days')}
        <Button variant="ghost" size="sm" onClick={() => setAdvanced((a) => !a)}>{advanced ? 'Fewer filters' : 'More filters'}</Button>
        {n > 0 && <Button variant="outline" size="sm" onClick={() => dispatch(clearFilters())}><X className="h-3.5 w-3.5" />Clear filters ({n})</Button>}
      </div>
      {advanced && (
        <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
          <div><Label htmlFor="f-company">Company</Label><Input id="f-company" {...text('company')} /></div>
          <div><Label htmlFor="f-role">Role</Label><Input id="f-role" {...text('role')} /></div>
          <div><Label htmlFor="f-recruiter">Recruiter</Label><Input id="f-recruiter" {...text('recruiter')} /></div>
          <div>
            <Label htmlFor="f-acct">Source account</Label>
            <Select id="f-acct" value={f.accountId} onChange={(e) => dispatch(setFilter({ key: 'accountId', value: e.target.value }))}>
              <option value="">All accounts</option>
              {accounts.map((a) => <option key={a.id} value={a.id}>{a.email}</option>)}
            </Select>
          </div>
          <div><Label htmlFor="f-af">Applied from</Label><Input id="f-af" {...date('appliedFrom')} /></div>
          <div><Label htmlFor="f-at">Applied to</Label><Input id="f-at" {...date('appliedTo')} /></div>
          <div><Label htmlFor="f-lf">Last activity from</Label><Input id="f-lf" {...date('activityFrom')} /></div>
          <div><Label htmlFor="f-lt">Last activity to</Label><Input id="f-lt" {...date('activityTo')} /></div>
        </div>
      )}
    </div>
  )
}
