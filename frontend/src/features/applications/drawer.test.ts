import { GraphQLError } from 'graphql'
import { ApolloError } from '@apollo/client'
import { isVersionConflict } from '@/lib/errors'
import { buildInput, initForm, CONFLICT_MESSAGE } from './ApplicationDrawer'
import type { AppDetail } from '@/lib/types'

const detail: AppDetail = {
  summary: {
    id: '1', orchestratorId: 'o', company: 'Acme', role: 'SWE', status: 'APPLIED', interviewRound: null, interviewType: null, jobUrl: null,
    externalJobId: null, applicationDate: '2026-12-01T00:00:00Z', lastActivityAt: null, nextAction: null, nextActionAt: null,
    recruiterName: null, recruiterEmail: null, sourceAccount: null, actionRequired: false, version: 4,
  },
  notes: null, manualFields: [], events: [], tasks: [], contacts: [],
}

describe('version conflicts', () => {
  it('recognises the VERSION_CONFLICT code', () => {
    const err = new ApolloError({ graphQLErrors: [new GraphQLError('stale', { extensions: { code: 'VERSION_CONFLICT' } })] })
    expect(isVersionConflict(err)).toBe(true)
    expect(isVersionConflict(new Error('boom'))).toBe(false)
    expect(CONFLICT_MESSAGE).toMatch(/latest version has been loaded/)
  })
})

describe('buildInput', () => {
  it('sends only changed fields so untouched fields stay automatic', () => {
    const base = initForm(detail)
    expect(buildInput({ ...base }, base)).toEqual({})
    expect(buildInput({ ...base, status: 'OFFER', notes: 'hi' }, base)).toEqual({ status: 'OFFER', notes: 'hi' })
  })
  it('clears dates explicitly', () => {
    const base = initForm(detail)
    expect(buildInput({ ...base, applicationDate: '' }, base)).toEqual({ clearApplicationDate: true })
  })
})
