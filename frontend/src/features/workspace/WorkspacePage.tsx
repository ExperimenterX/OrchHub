import { useState } from 'react'
import { useMutation, useQuery } from '@apollo/client'
import { useNavigate } from 'react-router-dom'
import { Briefcase, Users, HeartPulse, Receipt, type LucideIcon } from 'lucide-react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Button } from '@/components/ui/button'
import { Badge } from '@/components/ui/badge'
import { ErrorNote, Spinner } from '@/components/Spinner'
import { ACTIVATE, ORCHESTRATORS, TEMPLATES } from '@/lib/queries'
import { ORCH_STATUS_LABEL, ORCH_STATUS_TONE } from '@/lib/orch'
import type { Orchestrator, Template } from '@/lib/types'
import { useAppDispatch } from '@/store'
import { toast } from '@/store/uiSlice'
import { errorText } from '@/lib/errors'
import { cn } from '@/lib/utils'

const ICONS: Record<string, LucideIcon> = { briefcase: Briefcase, users: Users, 'heart-pulse': HeartPulse, receipt: Receipt }

/** Where the user lands after leaving/avoiding an orchestrator: one card per template. */
export default function WorkspacePage() {
  const tpl = useQuery<{ orchestratorTemplates: Template[] }>(TEMPLATES)
  const orch = useQuery<{ orchestrators: Orchestrator[] }>(ORCHESTRATORS)
  const [activate] = useMutation<{ activateOrchestrator: Orchestrator }>(ACTIVATE, { refetchQueries: ['Orchestrators'] })
  const [busy, setBusy] = useState<string | null>(null)
  const nav = useNavigate()
  const dispatch = useAppDispatch()

  const open = async (t: Template, existing?: Orchestrator) => {
    if (busy) return // a double click must not fire a second activation
    setBusy(t.id)
    try {
      // activation is idempotent (get-or-create), so it is safe to call again for an existing instance
      const inst = existing ?? (await activate({ variables: { templateId: t.id } })).data?.activateOrchestrator
      if (!inst) throw new Error('Activation returned nothing')
      nav(inst.onboardingComplete ? `/o/${inst.id}/dashboard` : `/o/${inst.id}/onboarding`)
    } catch (e) {
      dispatch(toast('error', errorText(e)))
    } finally {
      setBusy(null)
    }
  }

  const templates = tpl.data?.orchestratorTemplates
  return (
    <div>
      <h1 className="text-[20px] font-bold">Workspace</h1>
      <p className="mb-4 mt-0.5 text-[13px] text-ink-soft">Choose what you want OrchHub to keep track of for you.</p>
      {tpl.loading && !templates && <Spinner />}
      {tpl.error && !templates && <ErrorNote message={`Could not load orchestrators: ${tpl.error.message}`} onRetry={() => tpl.refetch()} />}
      <ul className="grid gap-4 md:grid-cols-2 xl:grid-cols-4" aria-label="Orchestrator templates">
        {templates?.map((t) => {
          const existing = orch.data?.orchestrators.find((o) => o.templateId === t.id)
          const available = t.availability === 'AVAILABLE'
          const Icon = ICONS[t.icon] ?? Briefcase
          return (
            <li key={t.id}>
              <Card className={cn('h-full rounded-[18px]', available ? 'bg-white' : 'border-dashed bg-white/60')} data-testid={`card-${t.id}`}>
                <CardHeader className="flex flex-row items-start justify-between gap-2">
                  <div className="flex items-center gap-2.5"><span className={cn('flex h-9 w-9 items-center justify-center rounded-[10px]', available ? 'bg-brand-soft text-primary-dark' : 'bg-[#e8ecf1] text-ink-soft')}><Icon className="h-[18px] w-[18px]" aria-hidden /></span><CardTitle>{t.name}</CardTitle></div>
                  {!available && <Badge className="bg-[#e8ecf1] text-ink-soft">Coming soon</Badge>}
                  {available && existing && <Badge className={ORCH_STATUS_TONE[existing.status]}>{ORCH_STATUS_LABEL[existing.status]}</Badge>}
                </CardHeader>
                <CardContent className="space-y-4 text-sm">
                  <p className="text-ink-soft">{t.description}</p>
                  <Button disabled={!available || busy !== null} aria-disabled={!available} onClick={() => open(t, existing)}>
                    {!available ? 'Coming soon' : busy === t.id ? 'Opening…' : existing ? (existing.onboardingComplete ? 'Open' : 'Continue setup') : 'Get started'}
                  </Button>
                </CardContent>
              </Card>
            </li>
          )
        })}
      </ul>
    </div>
  )
}
