import { ApolloClient, HttpLink, InMemoryCache } from '@apollo/client'

export { isUnauthenticated } from './errors'

export function makeCache() {
  return new InMemoryCache({
    typePolicies: {
      Query: {
        fields: {
          // pages are keyed by their variables (never merged across filters / orchestrators)
          applications: { keyArgs: ['orchestratorId', 'filter', 'sort', 'page', 'pageSize'] },
          tasks: { keyArgs: ['orchestratorId', 'applicationId', 'status'] },
        },
      },
      // an application detail has no id of its own: it is the same entity as its summary row
      ApplicationDetail: { keyFields: ['summary', ['id']] },
      Execution: { keyFields: ['id'] },
    },
  })
}

// Server data lives only in the Apollo cache. Cookies (HttpOnly) carry the session; no token in JS.
export const apollo = new ApolloClient({
  link: new HttpLink({ uri: '/graphql', credentials: 'same-origin' }),
  cache: makeCache(),
  defaultOptions: { watchQuery: { errorPolicy: 'all' } },
})
