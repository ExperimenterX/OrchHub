import { useQuery } from '@apollo/client'
import { Link, NavLink, Outlet, useLocation, useMatch } from 'react-router-dom'
import { LayoutDashboard, ListChecks, Inbox, History, Plug, Settings, Boxes, Menu, X, LogOut, ChevronDown } from 'lucide-react'
import { useEffect, useRef, useState } from 'react'
import { ME, ORCHESTRATORS } from '@/lib/queries'
import type { Orchestrator, User } from '@/lib/types'
import { ORCH_STATUS_DOT, ORCH_STATUS_LABEL } from '@/lib/orch'
import { useAppDispatch, useAppSelector } from '@/store'
import { setSidebar } from '@/store/uiSlice'
import { signOut } from '@/features/auth/AuthGate'
import { cn } from '@/lib/utils'

/** Section tab inside the header's dark translucent track (white text on dark: AA contrast over the whole gradient). */
const tabCls = ({ isActive }: { isActive: boolean }) =>
  cn('flex items-center gap-1.5 whitespace-nowrap rounded-[7px] px-3 py-1.5 text-[13px] font-semibold',
    isActive ? 'bg-white text-ink' : 'text-white hover:bg-white/15')

/** Reusable OrchHub shell: compact branded header with the orchestrator switcher, per-orchestrator sections, integrations, settings and account. */
export default function AppShell() {
  const dispatch = useAppDispatch()
  const open = useAppSelector((s) => s.ui.sidebarOpen)
  const loc = useLocation()
  const onboarding = /\/onboarding$/.test(loc.pathname)
  useEffect(() => { dispatch(setSidebar(false)) }, [loc.pathname, dispatch])
  useEffect(() => {
    document.body.classList.toggle('on-brand', onboarding)
    return () => document.body.classList.remove('on-brand')
  }, [onboarding])

  return (
    <div className="min-h-screen">
      <header className="bg-header on-dark sticky top-0 z-30 shadow-header">
        <div className="mx-auto flex max-w-[1500px] items-center gap-3 px-4 py-2 md:px-6">
          <button className="rounded p-1.5 text-white hover:bg-white/15 md:hidden" aria-label={open ? 'Close navigation' : 'Open navigation'} aria-expanded={open}
            onClick={() => dispatch(setSidebar(!open))}>{open ? <X className="h-5 w-5" /> : <Menu className="h-5 w-5" />}</button>
          <Link to="/" className="text-[20px] font-bold leading-none tracking-tight text-white">OrchHub</Link>
          <nav aria-label="Main" className="hidden min-w-0 flex-1 items-center gap-2 md:flex"><HeaderNav /></nav>
          <div className="ml-auto flex items-center gap-1 rounded-full bg-white/85 px-2 py-1 text-[13px] text-ink">
            <LiveDot />
            <NavLink to="/integrations" className={({ isActive }) => cn('flex items-center gap-1.5 rounded-full px-2.5 py-1 font-semibold hover:bg-brand-soft', isActive && 'bg-brand-soft text-primary-dark')}><Plug className="h-4 w-4" /><span className="hidden lg:inline">Integrations</span><span className="sr-only lg:hidden">Integrations</span></NavLink>
            <NavLink to="/settings" className={({ isActive }) => cn('flex items-center gap-1.5 rounded-full px-2.5 py-1 font-semibold hover:bg-brand-soft', isActive && 'bg-brand-soft text-primary-dark')}><Settings className="h-4 w-4" /><span className="hidden lg:inline">Settings</span><span className="sr-only lg:hidden">Settings</span></NavLink>
            <UserMenu />
          </div>
        </div>
        {open && (
          <nav aria-label="Main (mobile)" className="border-t border-white/20 bg-[#031f19]/95 px-4 py-3 md:hidden"><HeaderNav stacked /></nav>
        )}
      </header>
      <main className="mx-auto max-w-[1500px] min-w-0 overflow-x-clip px-4 py-5 md:px-6"><Outlet /></main>
    </div>
  )
}

function LiveDot() {
  const wsStatus = useAppSelector((s) => s.ws.status)
  const label = wsStatus === 'open' ? 'Live' : wsStatus === 'reconnecting' ? 'Reconnecting…' : 'Offline'
  return (
    <span title={`Live updates: ${wsStatus}`} className="hidden items-center gap-1.5 px-2 text-xs font-semibold text-ink-soft sm:flex">
      <span className={cn('h-2 w-2 rounded-full', wsStatus === 'open' ? 'bg-good' : wsStatus === 'closed' ? 'bg-muted-foreground' : 'bg-warning')} />{label}
    </span>
  )
}

function HeaderNav({ stacked }: { stacked?: boolean }) {
  const { data } = useQuery<{ orchestrators: Orchestrator[] }>(ORCHESTRATORS)
  const current = useMatch('/o/:id/*')?.params.id
  const orchs = data?.orchestrators ?? []
  const cur = orchs.find((o) => o.id === current)
  return (
    <div className={cn('flex gap-2', stacked ? 'flex-col items-stretch' : 'min-w-0 items-center')}>
      <NavLink to="/workspace" className={tabCls}><Boxes className="h-4 w-4" />Workspace</NavLink>
      {orchs.length > 0 && <OrchSwitcher orchs={orchs} current={cur} />}
      {cur && cur.onboardingComplete && (
        <ul className={cn('flex gap-0.5 rounded-[9px] bg-black/25 p-[3px]', stacked && 'flex-col')} aria-label={`${cur.name} sections`}>
          <li><NavLink to={`/o/${cur.id}/dashboard`} className={tabCls}><LayoutDashboard className="h-4 w-4" />Dashboard</NavLink></li>
          <li><NavLink to={`/o/${cur.id}/tasks`} className={tabCls}><ListChecks className="h-4 w-4" />Tasks</NavLink></li>
          <li><NavLink to={`/o/${cur.id}/review`} className={tabCls}><Inbox className="h-4 w-4" />Review</NavLink></li>
          <li><NavLink to={`/o/${cur.id}/sync`} className={tabCls}><History className="h-4 w-4" />Sync history</NavLink></li>
        </ul>
      )}
    </div>
  )
}

/** Orchestrator selection: a compact dropdown (10px radius, menu shadow) listing the user's enabled orchestrators. */
function OrchSwitcher({ orchs, current }: { orchs: Orchestrator[]; current?: Orchestrator }) {
  const [open, setOpen] = useState(false)
  const ref = useRef<HTMLDivElement>(null)
  useEffect(() => {
    const h = (e: MouseEvent) => { if (!ref.current?.contains(e.target as Node)) setOpen(false) }
    const k = (e: KeyboardEvent) => { if (e.key === 'Escape') setOpen(false) }
    document.addEventListener('mousedown', h); document.addEventListener('keydown', k)
    return () => { document.removeEventListener('mousedown', h); document.removeEventListener('keydown', k) }
  }, [])
  return (
    <div className="relative" ref={ref}>
      <button aria-haspopup="menu" aria-expanded={open} onClick={() => setOpen((o) => !o)}
        className="flex items-center gap-2 rounded-[7px] bg-black/25 px-3 py-1.5 text-[13px] font-semibold text-white hover:bg-black/35">
        {current && <span className={cn('h-2 w-2 rounded-full', ORCH_STATUS_DOT[current.status])} aria-hidden />}
        <span className="max-w-[200px] truncate">{current?.name ?? 'Orchestrators'}</span><ChevronDown className="h-3.5 w-3.5" aria-hidden />
      </button>
      {open && (
        <ul role="menu" className="absolute left-0 z-40 mt-1.5 w-64 rounded-[10px] border border-border bg-white p-1 text-ink shadow-menu">
          {orchs.map((o) => (
            <li key={o.id} role="none">
              <NavLink role="menuitem" onClick={() => setOpen(false)} to={o.onboardingComplete ? `/o/${o.id}/dashboard` : `/o/${o.id}/onboarding`}
                className={cn('flex items-center gap-2 rounded-lg px-3 py-2 text-[13px] hover:bg-brand-soft', current?.id === o.id && 'bg-brand-soft font-semibold')}>
                <span className={cn('h-2 w-2 shrink-0 rounded-full', ORCH_STATUS_DOT[o.status])} aria-hidden />
                <span className="truncate">{o.name}</span><span className="ml-auto text-xs text-muted-foreground">{ORCH_STATUS_LABEL[o.status]}</span>
              </NavLink>
            </li>
          ))}
        </ul>
      )}
    </div>
  )
}

function UserMenu() {
  const { data } = useQuery<{ me: User }>(ME)
  const [open, setOpen] = useState(false)
  const ref = useRef<HTMLDivElement>(null)
  useEffect(() => {
    const h = (e: MouseEvent) => { if (!ref.current?.contains(e.target as Node)) setOpen(false) }
    const k = (e: KeyboardEvent) => { if (e.key === 'Escape') setOpen(false) }
    document.addEventListener('mousedown', h); document.addEventListener('keydown', k)
    return () => { document.removeEventListener('mousedown', h); document.removeEventListener('keydown', k) }
  }, [])
  const me = data?.me
  if (!me) return null
  const initial = (me.displayName || me.email).slice(0, 1).toUpperCase()
  return (
    <div className="relative" ref={ref}>
      <button aria-haspopup="menu" aria-expanded={open} aria-label="Account menu" onClick={() => setOpen((o) => !o)} className="flex items-center gap-2 rounded-full px-1.5 py-0.5 hover:bg-brand-soft">
        {me.pictureUrl
          ? <img src={me.pictureUrl} alt="" className="h-6 w-6 rounded-full" referrerPolicy="no-referrer" />
          : <span className="flex h-6 w-6 items-center justify-center rounded-full bg-primary-dark text-xs font-bold text-white" aria-hidden>{initial}</span>}
        <span className="hidden max-w-[180px] truncate text-ink-soft xl:inline">{me.email}</span>
      </button>
      {open && (
        <div role="menu" className="absolute right-0 z-40 mt-2 w-60 rounded-[10px] border border-border bg-white p-1 text-ink shadow-menu">
          <div className="px-3 py-2 text-xs text-muted-foreground">{me.displayName && <div className="font-semibold text-foreground">{me.displayName}</div>}{me.email}</div>
          <Link role="menuitem" to="/settings" className="block rounded-lg px-3 py-2 text-[13px] hover:bg-brand-soft" onClick={() => setOpen(false)}>Account settings</Link>
          <button role="menuitem" className="flex w-full items-center gap-2 rounded-lg px-3 py-2 text-left text-[13px] hover:bg-brand-soft" onClick={signOut}><LogOut className="h-4 w-4" />Sign out</button>
        </div>
      )}
    </div>
  )
}
