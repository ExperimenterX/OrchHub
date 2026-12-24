import { decideLanding, onboardingStep, DEFAULT_WINDOW, HISTORY_OPTIONS, isRunning } from './routing'
import type { Execution, Orchestrator } from './types'

const o = (p: Partial<Orchestrator> & { id?: string }) => ({ id: 'a', status: 'ACTIVE' as const, onboardingComplete: false, latestExecution: null, ...p })
const ex = (status: string): Execution => ({
  id: 'e', kind: 'initial', status, discovered: 0, processed: 0, relevant: 0, applicationsCreated: 0, applicationsUpdated: 0,
  duplicatesSkipped: 0, failed: 0, error: null, correlationId: 'c', createdAt: '', startedAt: null, finishedAt: null,
})

describe('decideLanding', () => {
  it('sends new users to the workspace cards', () => expect(decideLanding([])).toBe('/workspace'))
  it('sends existing users straight to the dashboard (skips onboarding)', () => {
    expect(decideLanding([o({ id: 'x', onboardingComplete: true })])).toBe('/o/x/dashboard')
  })
  it('prefers an ACTIVE completed orchestrator', () => {
    expect(decideLanding([o({ id: 'p', status: 'PAUSED', onboardingComplete: true }), o({ id: 'q', onboardingComplete: true })])).toBe('/o/q/dashboard')
  })
  it('resumes unfinished onboarding', () => {
    expect(decideLanding([o({ id: 'u', status: 'READY' })])).toBe('/o/u/onboarding')
  })
})

describe('onboardingStep', () => {
  it.each([
    ['INITIALIZING', 'initializing'], ['AWAITING_INTEGRATION', 'connect'], ['AWAITING_CONFIGURATION', 'history'],
    ['READY', 'confirm'], ['NEEDS_REAUTH', 'connect'],
  ] as const)('%s -> %s', (status, step) => expect(onboardingStep(o({ status }))).toBe(step))

  it('shows progress after confirming and while running, then done', () => {
    expect(onboardingStep(o({ status: 'READY' }), { started: true })).toBe('progress')
    expect(onboardingStep(o({ status: 'ACTIVE', onboardingComplete: true, latestExecution: ex('running') }))).toBe('progress')
    expect(onboardingStep(o({ status: 'ACTIVE', onboardingComplete: true, latestExecution: ex('completed') }))).toBe('done')
    expect(onboardingStep(o({ status: 'ACTIVE', onboardingComplete: true, latestExecution: ex('failed') }), { started: true })).toBe('failed')
  })
  it('detects running executions', () => {
    expect(isRunning(ex('queued'))).toBe(true)
    expect(isRunning(ex('completed'))).toBe(false)
    expect(isRunning(null)).toBe(false)
  })
})

describe('history options', () => {
  it('defaults to the last 24 hours and offers four choices', () => {
    expect(DEFAULT_WINDOW).toBe('LAST_24_HOURS')
    expect(HISTORY_OPTIONS.map((h) => h.value)).toEqual(['LAST_24_HOURS', 'LAST_7_DAYS', 'LAST_30_DAYS', 'FROM_NOW'])
  })
})
