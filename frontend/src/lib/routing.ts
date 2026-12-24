import type { Execution, HistoryWindow, Orchestrator } from './types'

/** Where a signed-in user lands at "/". Pure so it can be unit-tested without rendering. */
export function decideLanding(orchestrators: Pick<Orchestrator, 'id' | 'status' | 'onboardingComplete'>[]): string {
  if (orchestrators.length === 0) return '/workspace' // new user: show the workspace cards
  // existing users never repeat onboarding: go to the workspace they already use
  const done = orchestrators.filter((o) => o.onboardingComplete)
  if (done.length > 0) {
    const pick = done.find((o) => o.status === 'ACTIVE') ?? done.find((o) => o.status !== 'DISABLED') ?? done[0]
    return `/o/${pick.id}/dashboard`
  }
  // an instance exists but the user has not confirmed tracking yet: resume where they left off
  return `/o/${orchestrators[0].id}/onboarding`
}

export type OnboardingStep = 'initializing' | 'connect' | 'history' | 'confirm' | 'progress' | 'failed' | 'done'

const RUNNING = new Set(['queued', 'running', 'paused'])
export const isRunning = (e?: Pick<Execution, 'status'> | null) => !!e && RUNNING.has(e.status)

/**
 * Onboarding is driven by the server-side orchestrator state, so a refresh or a return visit resumes at the
 * right step. `started` is true right after the user confirmed in this page (keeps the progress screen up
 * even before the first execution row is visible).
 */
export function onboardingStep(
  o: Pick<Orchestrator, 'status' | 'onboardingComplete' | 'latestExecution'>,
  opts: { started?: boolean } = {},
): OnboardingStep {
  const ex = o.latestExecution
  if (o.onboardingComplete || opts.started) {
    if (isRunning(ex) || (opts.started && !ex)) return 'progress'
    if (ex && ex.status === 'failed' && opts.started) return 'failed'
    return 'done' // finished (or never started tracking after the fact): go to the dashboard
  }
  switch (o.status) {
    case 'INITIALIZING': return 'initializing'
    case 'AWAITING_INTEGRATION': return 'connect'
    case 'AWAITING_CONFIGURATION': return 'history'
    case 'READY': return 'confirm'
    case 'NEEDS_REAUTH': return 'connect'
    default: return 'history'
  }
}

export const HISTORY_OPTIONS: { value: HistoryWindow; label: string; hint: string }[] = [
  { value: 'LAST_24_HOURS', label: 'Last 24 hours', hint: 'Recommended: quick to start, picks up very recent applications.' },
  { value: 'LAST_7_DAYS', label: 'Last 7 days', hint: 'Import about a week of job-related email.' },
  { value: 'LAST_30_DAYS', label: 'Last 30 days', hint: 'Import about a month of job-related email.' },
  { value: 'FROM_NOW', label: 'Start tracking from now', hint: 'Do not import anything old; track only new email from this moment.' },
]
export const DEFAULT_WINDOW: HistoryWindow = 'LAST_24_HOURS'
export const windowLabel = (w: HistoryWindow | null | undefined) => HISTORY_OPTIONS.find((o) => o.value === w)?.label ?? 'Not chosen yet'

/** Percentage of an execution that has settled, or null while the size is still unknown. */
export function syncPercent(s: Pick<Execution, 'discovered' | 'processed' | 'failed' | 'duplicatesSkipped' | 'status'>): number | null {
  if (s.status === 'completed') return 100
  const total = s.discovered - s.duplicatesSkipped
  if (total <= 0) return null
  return Math.min(100, Math.round(((s.processed + s.failed) / total) * 100))
}
