import { readFileSync } from 'node:fs'
import path from 'node:path'
import { describe, expect, it } from 'vitest'

const css = readFileSync(path.resolve(process.cwd(), 'src/index.css'), 'utf8')

describe('design tokens', () => {
  it.each([
    ['--brand', '#16b396'], ['--brand-hover', '#12a085'], ['--brand-dark', '#0b7462'], ['--brand-ink', '#04281f'], ['--brand-soft', '#e3f6f1'],
    ['--ink', '#172033'], ['--ink-soft', '#475467'], ['--muted', '#6a7485'], ['--line', '#e1e6ef'], ['--canvas', '#f4f9f8'],
    ['--good', '#17663a'], ['--warning', '#93500b'], ['--critical', '#a12622'],
  ])('%s is %s', (name, value) => {
    expect(css).toContain(`${name}: ${value};`)
  })
  it('defines the brand gradients, shadows and reduced-motion support', () => {
    expect(css).toContain('#031f19 0%, #0a5a4a 34%, #12a085 68%, #6fe0c8 100%')
    expect(css).toContain('#021f19 0%, #0a5a4a 38%, #16b396 72%, #8df0d6 100%')
    expect(css).toContain('0 4px 18px rgb(3 31 25 / 28%)')
    expect(css).toContain('prefers-reduced-motion: reduce')
  })
  it('does not load external fonts', () => { expect(css).not.toMatch(/fonts\.googleapis|@import url/) })
})
