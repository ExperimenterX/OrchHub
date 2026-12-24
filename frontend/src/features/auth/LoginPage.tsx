import { useEffect, useState } from 'react'
import { useNavigate } from 'react-router-dom'
import { Button } from '@/components/ui/button'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Input, Label } from '@/components/ui/input'
import { apollo } from '@/lib/apollo'

interface AuthConfig { devAuth: boolean; googleConfigured: boolean; gmailProvider: string }

export const AUTH_ERRORS: Record<string, string> = {
  access_denied: 'Google sign-in was cancelled.',
  invalid_state: 'The sign-in attempt expired or was tampered with. Please try again.',
  exchange_failed: 'Google could not verify the sign-in. Please try again.',
  no_email: 'Google did not return a verified email address.',
  server: 'Something went wrong on our side. Please try again.',
}
export const authErrorMessage = (code: string | null): string | null =>
  code ? AUTH_ERRORS[code] ?? `Sign-in failed (${code}).` : null

export default function LoginPage() {
  const [cfg, setCfg] = useState<AuthConfig | null>(null)
  const [email, setEmail] = useState('')
  const [err, setErr] = useState<string | null>(authErrorMessage(new URLSearchParams(location.search).get('auth_error')))
  const nav = useNavigate()

  useEffect(() => {
    fetch('/auth/config').then((r) => r.json()).then(setCfg).catch(() => setErr('Cannot reach the OrchHub server'))
  }, [])

  const devLogin = async (e: React.FormEvent) => {
    e.preventDefault()
    const r = await fetch('/auth/dev-login', { method: 'POST', credentials: 'same-origin', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ email }) })
    if (!r.ok) { setErr('Login failed'); return }
    await apollo.resetStore()
    nav('/')
  }

  return (
    <div className="bg-onboarding flex min-h-screen flex-col items-center justify-center gap-5 p-4">
      <div className="text-center text-white">
        <div className="text-[20px] font-bold tracking-tight">OrchHub</div>
        <p className="mt-1 text-[13px] text-white/90">Orchestrators that keep track of the paperwork in your inbox.</p>
      </div>
      <Card className="w-full max-w-sm rounded-[18px] shadow-dialog">
        <CardHeader><CardTitle className="text-2xl font-bold">Sign in</CardTitle></CardHeader>
        <CardContent className="space-y-4">
          <p className="text-sm text-muted-foreground">Signing in with Google only identifies you. Mailbox access is requested separately, later, and is read-only.</p>
          {err && <p role="alert" className="rounded bg-critical-soft p-2 text-sm text-critical">{err}</p>}
          {cfg && (
            <>
              <Button className="w-full" asChild={cfg.googleConfigured} disabled={!cfg.googleConfigured}>
                {cfg.googleConfigured ? <a href="/auth/google/start">Continue with Google</a> : <span>Continue with Google (not configured)</span>}
              </Button>
              {!cfg.googleConfigured && (
                <p className="text-xs text-muted-foreground">Google OAuth credentials are placeholders. Set GOOGLE_CLIENT_ID / GOOGLE_CLIENT_SECRET on the server.</p>
              )}
              {cfg.devAuth && (
                <form onSubmit={devLogin} className="space-y-2 border-t border-border pt-4">
                  <Label htmlFor="dev-email">Development login (DEV_AUTH=true)</Label>
                  <Input id="dev-email" type="email" required value={email} onChange={(e) => setEmail(e.target.value)} placeholder="you@example.com" />
                  <Button type="submit" variant="outline" className="w-full">Dev sign in</Button>
                </form>
              )}
            </>
          )}
        </CardContent>
      </Card>
    </div>
  )
}
