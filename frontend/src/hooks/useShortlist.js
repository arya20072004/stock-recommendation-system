import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { fetchJson } from '../api/client'
import { useMe } from './useAuth'

const TEN_MINUTES = 10 * 60 * 1000

/** Tonight's shortlist (latest when `date` is empty). */
export const useShortlist = (date) => useQuery({
  queryKey: ['shortlist', date || 'latest'],
  queryFn: () => fetchJson(`/api/shortlist${date ? `?date=${encodeURIComponent(date)}` : ''}`),
  staleTime: TEN_MINUTES,
})

// Keyed by account: sizes come from the user's own capital.
const useSizingKey = () => ['sizing', useMe().data?.id]

/** Share counts for every BUY on the latest sheet, keyed by symbol; empty until capital is entered. */
export const useSizing = () => useQuery({ queryKey: useSizingKey(), queryFn: () => fetchJson('/api/sizing'), staleTime: TEN_MINUTES })

export function useSaveSizing() {
  const client = useQueryClient()
  const queryKey = useSizingKey()
  return useMutation({
    mutationFn: (settings) => fetchJson('/api/sizing', { method: 'PUT', body: JSON.stringify(settings) }),
    onSuccess: (body) => client.setQueryData(queryKey, body),
  })
}
