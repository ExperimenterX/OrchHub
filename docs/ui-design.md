# UI design system (JobCraft-inspired, light theme)

Tokens live in `frontend/src/index.css` (`:root` CSS variables mapped into the Tailwind `@theme`); `src/design-tokens.test.ts` pins the spec values.

- **Brand areas only** use gradients: the compact application header (`.bg-header`), the onboarding/splash background (`.bg-onboarding`, `body.on-brand` on the onboarding route) and the canvas wash behind the app.
- **Type scale** (Tailwind sizes remapped): 13px body/buttons/inputs, 12px secondary, 15px section headings, 20px page/app title, 26px onboarding headings; table headings 11.5px/600; `.section-label` is the 12px/700/0.1em uppercase label.
- **Components**: button 7px radius (primary teal + dark green text, `secondary` soft teal, `ghost`), inputs 8px/`#cbd5e1` with a teal focus ring, cards 12px/18px (onboarding and workspace cards 18px), dropdowns 10px, dialogs 12px with translucent backdrop, status chips use the semantic soft colours (`src/lib/status.ts`, `src/lib/orch.ts`), compact tables, `.tabs`/`.tab`, toasts with `--shadow-toast`.
- **Navigation**: header with the orchestrator switcher, per-orchestrator section tabs (Dashboard, Tasks, Review, Sync history), Integrations, Settings and the account menu. Below `md` it collapses into a hamburger panel.
- **Execution progress** (`components/ExecutionProgress.tsx`): overall bar, three stages, counters, and plain-language partial-failure / failure messages with an actionable hint (`failureHint`).
- **Accessibility**: visible focus ring everywhere, `aria-current`/`aria-expanded` on nav and menus, header text sits on dark translucent tracks or light pills (AA over the whole gradient), link/teal text on white uses `--brand-dark`, `prefers-reduced-motion` disables animation/transition.
- **Visual check**: `.tools/e2e/ui_redesign.mjs` (Playwright, mocked GraphQL) writes screenshots to `.tools/e2e/shots-redesign/`.
