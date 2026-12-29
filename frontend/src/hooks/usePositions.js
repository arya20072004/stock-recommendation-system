import { useMemo } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { useMe } from './useAuth'
import { closePosition, createPosition, deletePosition, fetchPositions, reopenPosition, updatePosition } from '../api/positions'

// Keyed by account, so one person's holdings are never shown to the next on a shared browser.
const useKey = () => ['positions', useMe().data?.id]

/** The user's saved positions with live advice. */
export const usePositions = () => useQuery({ queryKey: useKey(), queryFn: fetchPositions, staleTime: 60 * 1000 })

/** Open positions keyed by symbol (several lots of one stock become a list). */
export function useHoldingsBySymbol() {
  const { data } = usePositions()
  return useMemo(() => {
    const map = new Map()
    for (const p of data?.data ?? []) {
      if (p.status !== 'OPEN') continue
      map.set(p.symbol, [...(map.get(p.symbol) ?? []), p])
    }
    return map
  }, [data])
}

/** create / update / close / reopen / remove, each refreshing the list when it succeeds. */
export function usePositionActions() {
  const client = useQueryClient()
  const queryKey = useKey()
  const options = { onSuccess: () => client.invalidateQueries({ queryKey }) }
  return {
    create: useMutation({ mutationFn: createPosition, ...options }),
    update: useMutation({ mutationFn: ({ id, ...changes }) => updatePosition(id, changes), ...options }),
    close: useMutation({ mutationFn: ({ id, ...sale }) => closePosition(id, sale), ...options }),
    reopen: useMutation({ mutationFn: reopenPosition, ...options }),
    remove: useMutation({ mutationFn: deletePosition, ...options }),
  }
}
