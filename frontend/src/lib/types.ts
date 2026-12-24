// Shapes of the GraphQL contract (docs/graphql-schema.graphql). Server data only; never copied into Redux.
import type { Status } from './status'

export type OrchestratorStatus =
  | 'INITIALIZING' | 'AWAITING_INTEGRATION' | 'AWAITING_CONFIGURATION' | 'READY'
  | 'ACTIVE' | 'PAUSED' | 'NEEDS_REAUTH' | 'DISABLED'
export type HistoryWindow = 'LAST_24_HOURS' | 'LAST_7_DAYS' | 'LAST_30_DAYS' | 'FROM_NOW'
export type Availability = 'AVAILABLE' | 'COMING_SOON'

export interface User { id: string; email: string; displayName: string | null; pictureUrl: string | null }

export interface Template {
  id: string; name: string; description: string; availability: Availability; icon: string
  requiredIntegrations: string[]; requiredPermissions: string[]
}

export interface Execution {
  id: string; kind: string; status: string
  discovered: number; processed: number; relevant: number
  applicationsCreated: number; applicationsUpdated: number; duplicatesSkipped: number; failed: number
  error: string | null; correlationId: string
  createdAt: string; startedAt: string | null; finishedAt: string | null
}

export interface Integration {
  id: string; provider: string; email: string; status: string; scopes: string[]
  readOnly: boolean; needsReauth: boolean; lastSyncedAt: string | null; createdAt: string
}

export interface Schedule { enabled: boolean; intervalMinutes: number; nextRunAt: string | null; lastRunAt: string | null }

export interface Orchestrator {
  id: string; templateId: string; name: string; status: OrchestratorStatus; onboardingComplete: boolean
  account: Integration | null; historyWindow: HistoryWindow | null; health: string
  lastError: string | null; lastSuccessAt: string | null; schedule: Schedule
  latestExecution: Execution | null; recentExecutions?: Execution[]; createdAt: string
}

export interface AppRow {
  id: string; orchestratorId: string; company: string; role: string | null; status: Status
  interviewRound: number | null; interviewType: string | null; jobUrl: string | null; externalJobId: string | null
  applicationDate: string | null; lastActivityAt: string | null; nextAction: string | null; nextActionAt: string | null
  recruiterName: string | null; recruiterEmail: string | null; sourceAccount: string | null
  actionRequired: boolean; version: number
}

export interface EventSource {
  sourceType: string; messageId: string | null; threadId: string | null; subject: string | null
  receivedAt: string | null; account: string | null
}
export interface AppEvent {
  id: string; eventType: string; statusFrom: Status | null; statusTo: Status | null
  interviewType: string | null; interviewRound: number | null; occurredAt: string; summary: string
  scheduledFor: string | null; deadline: string | null; source: EventSource | null
  confidence: number; actor: string; statusApplied: boolean
}
export interface Task {
  id: string; applicationId: string; company: string; role: string | null; kind: string; title: string
  dueAt: string | null; dueKind: string; status: string
}
export interface Contact { id: string; name: string; email: string; role: string | null }
export interface AppDetail {
  summary: AppRow; notes: string | null; manualFields: string[]
  events: AppEvent[]; tasks: Task[]; contacts: Contact[]
}

export interface Summary {
  total: number; actionRequired: number; upcomingAssessments: number; upcomingInterviews: number
  openReviews: number; recentlyUpdated: number; byStatus: { status: Status; count: number }[]
}

export interface ReviewItem {
  id: string; kind: string; reason: string; createdAt: string; proposedCompany: string | null
  proposedRole: string | null; proposedStatus: Status | null; source: EventSource | null; candidates: AppRow[]
}
