import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { changePassword, fetchMe, login, logout } from '../api/auth'

export const ME_KEY = ['me']

/** The signed-in account (null when signed out). Rechecked when the window regains focus. */
export const useMe = () => useQuery({ queryKey: ME_KEY, queryFn: fetchMe, staleTime: 5 * 60 * 1000, refetchOnWindowFocus: true })

export function useLogin() {
  const client = useQueryClient()
  return useMutation({ mutationFn: login, onSuccess: (me) => client.setQueryData(ME_KEY, me) })
}

/** Ends the session on the server, then drops everything this browser had loaded. */
export function useLogout() {
  const client = useQueryClient()
  return useMutation({
    mutationFn: logout,
    onSuccess: () => {
      client.setQueryData(ME_KEY, null)
      client.removeQueries({ predicate: q => q.queryKey[0] !== ME_KEY[0] })
    },
  })
}

export const useChangePassword = () => useMutation({ mutationFn: changePassword })
