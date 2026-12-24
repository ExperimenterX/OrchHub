import { gql } from '@apollo/client'

// Operation names matter: the realtime client refetches active queries by name (see lib/ws.ts).
// Server state lives in the Apollo cache only.

const EXECUTION = `id kind status discovered processed relevant applicationsCreated applicationsUpdated duplicatesSkipped
  failed error correlationId createdAt startedAt finishedAt`
const INTEGRATION = `id provider email status scopes readOnly needsReauth lastSyncedAt createdAt`
const ORCHESTRATOR = `id templateId name status onboardingComplete historyWindow health lastError lastSuccessAt createdAt
  schedule { enabled intervalMinutes nextRunAt lastRunAt }
  account { ${INTEGRATION} }
  latestExecution { ${EXECUTION} }`
const ROW = `id orchestratorId company role status interviewRound interviewType jobUrl externalJobId applicationDate
  lastActivityAt nextAction nextActionAt recruiterName recruiterEmail sourceAccount actionRequired version`
const EVENT = `id eventType statusFrom statusTo interviewType interviewRound occurredAt summary scheduledFor deadline
  confidence actor statusApplied source { sourceType messageId threadId subject receivedAt account }`
const TASK = `id applicationId company role kind title dueAt dueKind status`

export const ME = gql`query Me { me { id email displayName pictureUrl } }`

export const TEMPLATES = gql`query OrchestratorTemplates {
  orchestratorTemplates { id name description availability icon requiredIntegrations requiredPermissions }
}`

export const ORCHESTRATORS = gql`query Orchestrators { orchestrators { ${ORCHESTRATOR} } }`

export const ORCHESTRATOR_DETAIL = gql`query Orchestrator($id: ID!) {
  orchestrator(id: $id) { ${ORCHESTRATOR} recentExecutions(limit: 10) { ${EXECUTION} } }
}`

export const INTEGRATIONS = gql`query Integrations { integrations { ${INTEGRATION} } }`

export const APPLICATION_SUMMARY = gql`query ApplicationSummary($orchestratorId: ID) {
  applicationSummary(orchestratorId: $orchestratorId) {
    total actionRequired upcomingAssessments upcomingInterviews openReviews recentlyUpdated
    byStatus { status count }
  }
}`

export const APPLICATIONS = gql`query Applications($orchestratorId: ID, $filter: ApplicationFilter, $sort: ApplicationSort, $page: Int, $pageSize: Int) {
  applications(orchestratorId: $orchestratorId, filter: $filter, sort: $sort, page: $page, pageSize: $pageSize) {
    total totalPages page pageSize
    rows { ${ROW} }
  }
}`

export const APPLICATION = gql`query Application($id: ID!) {
  application(id: $id) {
    summary { ${ROW} }
    notes manualFields
    events(limit: 50) { ${EVENT} }
    tasks { ${TASK} }
    contacts { id name email role }
  }
}`

export const TASKS = gql`query Tasks($orchestratorId: ID, $applicationId: ID, $status: String) {
  tasks(orchestratorId: $orchestratorId, applicationId: $applicationId, status: $status, limit: 200) { ${TASK} }
}`

export const REVIEW_ITEMS = gql`query ReviewItems($orchestratorId: ID) {
  reviewItems(orchestratorId: $orchestratorId) {
    id kind reason createdAt proposedCompany proposedRole proposedStatus
    source { sourceType messageId threadId subject receivedAt account }
    candidates { ${ROW} }
  }
}`

export const ACTIVATE = gql`mutation ActivateOrchestrator($templateId: ID!) { activateOrchestrator(templateId: $templateId) { ${ORCHESTRATOR} } }`
export const CONFIGURE_IMPORT = gql`mutation ConfigureHistoricalImport($orchestratorId: ID!, $accountId: ID!, $window: HistoryWindow!) {
  configureHistoricalImport(orchestratorId: $orchestratorId, accountId: $accountId, window: $window) { ${ORCHESTRATOR} } }`
export const START_TRACKING = gql`mutation StartTracking($orchestratorId: ID!) { startTracking(orchestratorId: $orchestratorId) { ${EXECUTION} } }`
export const PAUSE = gql`mutation PauseOrchestrator($id: ID!) { pauseOrchestrator(id: $id) { id status } }`
export const RESUME = gql`mutation ResumeOrchestrator($id: ID!) { resumeOrchestrator(id: $id) { id status } }`
export const DISABLE = gql`mutation DisableOrchestrator($id: ID!) { disableOrchestrator(id: $id) { id status } }`
export const UPDATE_SCHEDULE = gql`mutation UpdateSchedule($id: ID!, $intervalMinutes: Int!) {
  updateSchedule(id: $id, intervalMinutes: $intervalMinutes) { id schedule { enabled intervalMinutes nextRunAt lastRunAt } } }`
export const TRIGGER_SYNC = gql`mutation TriggerSync($orchestratorId: ID!) { triggerSync(orchestratorId: $orchestratorId) { ${EXECUTION} } }`
export const DISCONNECT_INTEGRATION = gql`mutation DisconnectIntegration($accountId: ID!, $deleteData: Boolean) {
  disconnectIntegration(accountId: $accountId, deleteData: $deleteData) }`
export const UPDATE_APPLICATION = gql`mutation UpdateApplication($id: ID!, $expectedVersion: Int!, $input: ApplicationUpdateInput!) {
  updateApplication(id: $id, expectedVersion: $expectedVersion, input: $input) {
    summary { ${ROW} } notes manualFields
    events(limit: 50) { ${EVENT} } tasks { ${TASK} } contacts { id name email role }
  } }`
export const DELETE_APPLICATION = gql`mutation DeleteApplication($id: ID!) { deleteApplication(id: $id) }`
export const UPDATE_TASK = gql`mutation UpdateTask($id: ID!, $input: TaskUpdateInput!) { updateTask(id: $id, input: $input) }`
export const RESOLVE_REVIEW = gql`mutation ResolveReview($id: ID!, $action: ReviewAction!, $applicationId: ID) {
  resolveReview(id: $id, action: $action, applicationId: $applicationId) }`
export const DELETE_MY_DATA = gql`mutation DeleteMyData { deleteMyData }`
