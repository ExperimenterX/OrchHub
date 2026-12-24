import { Navigate, Route, Routes } from 'react-router-dom'
import { AuthGate } from '@/features/auth/AuthGate'
import LoginPage from '@/features/auth/LoginPage'
import AppShell from '@/features/shell/AppShell'
import Landing from '@/features/workspace/Landing'
import WorkspacePage from '@/features/workspace/WorkspacePage'
import OrchestratorLayout, { RequireOnboarded } from '@/features/orchestrator/OrchestratorLayout'
import OnboardingPage from '@/features/onboarding/OnboardingPage'
import DashboardPage from '@/features/dashboard/DashboardPage'
import TasksPage from '@/features/tasks/TasksPage'
import ReviewPage from '@/features/review/ReviewPage'
import SyncHistoryPage from '@/features/sync/SyncHistoryPage'
import IntegrationsPage from '@/features/integrations/IntegrationsPage'
import SettingsPage from '@/features/settings/SettingsPage'
import { Toasts } from '@/components/Toasts'

export default function App() {
  return (
    <>
      <Routes>
        <Route path="/login" element={<LoginPage />} />
        <Route element={<AuthGate />}>
          <Route element={<AppShell />}>
            <Route path="/" element={<Landing />} />
            <Route path="/workspace" element={<WorkspacePage />} />
            <Route path="/o/:id" element={<OrchestratorLayout />}>
              <Route index element={<Navigate to="dashboard" replace />} />
              <Route path="onboarding" element={<OnboardingPage />} />
              <Route element={<RequireOnboarded />}>
                <Route path="dashboard" element={<DashboardPage />} />
                <Route path="tasks" element={<TasksPage />} />
                <Route path="review" element={<ReviewPage />} />
                <Route path="sync" element={<SyncHistoryPage />} />
              </Route>
            </Route>
            <Route path="/integrations" element={<IntegrationsPage />} />
            <Route path="/settings" element={<SettingsPage />} />
          </Route>
        </Route>
        <Route path="*" element={<Navigate to="/" replace />} />
      </Routes>
      <Toasts />
    </>
  )
}
