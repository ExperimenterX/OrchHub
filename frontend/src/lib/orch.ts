import type { OrchestratorStatus } from './types'

export const ORCH_STATUS_LABEL: Record<OrchestratorStatus, string> = {
  INITIALIZING: 'Initializing', AWAITING_INTEGRATION: 'Needs Gmail', AWAITING_CONFIGURATION: 'Set up import',
  READY: 'Ready to start', ACTIVE: 'Active', PAUSED: 'Paused', NEEDS_REAUTH: 'Needs reauthorization', DISABLED: 'Disabled',
}

export const ORCH_STATUS_TONE: Record<OrchestratorStatus, string> = {
  INITIALIZING: 'bg-brand-soft text-primary-dark', AWAITING_INTEGRATION: 'bg-brand-soft text-primary-dark',
  AWAITING_CONFIGURATION: 'bg-brand-soft text-primary-dark', READY: 'bg-brand-soft text-primary-dark',
  ACTIVE: 'bg-good-soft text-good', PAUSED: 'bg-warning-soft text-warning',
  NEEDS_REAUTH: 'bg-critical-soft text-critical', DISABLED: 'bg-[#e8ecf1] text-ink-soft',
}

export const ORCH_STATUS_DOT: Record<OrchestratorStatus, string> = {
  INITIALIZING: 'bg-brand', AWAITING_INTEGRATION: 'bg-brand', AWAITING_CONFIGURATION: 'bg-brand', READY: 'bg-brand',
  ACTIVE: 'bg-good', PAUSED: 'bg-warning', NEEDS_REAUTH: 'bg-critical', DISABLED: 'bg-muted-foreground',
}

export const HEALTH_TONE: Record<string, string> = {
  healthy: 'bg-good-soft text-good', degraded: 'bg-warning-soft text-warning',
  failing: 'bg-critical-soft text-critical', unknown: 'bg-[#e8ecf1] text-ink-soft',
}

/** Gmail authorization (read-only) is a separate consent from Google sign-in. */
export const gmailConnectUrl = (orchestratorId?: string) =>
  orchestratorId ? `/auth/gmail/start?orchestrator=${encodeURIComponent(orchestratorId)}` : '/auth/gmail/start'
