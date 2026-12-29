import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { fetchJson } from '../api/client'
import { useMe } from './useAuth'

const useKey = () => ['alerts', useMe().data?.id]

/** Whether this account gets Telegram alerts. */
export const useAlerts = () => useQuery({ queryKey: useKey(), queryFn: () => fetchJson('/api/alerts').then(r => r.data) })

/** A one-time Telegram link for this account. */
export const useAlertLink = () => useMutation({ mutationFn: () => fetchJson('/api/alerts/link', { method: 'POST' }).then(r => r.data) })

function useStatusChange(path, method) {
  const client = useQueryClient()
  const queryKey = useKey()
  return useMutation({
    mutationFn: () => fetchJson(path, { method }).then(r => r.data),
    onSuccess: (status) => client.setQueryData(queryKey, status),
  })
}
export const useCheckAlerts = () => useStatusChange('/api/alerts/check', 'POST')
export const useStopAlerts = () => useStatusChange('/api/alerts', 'DELETE')
