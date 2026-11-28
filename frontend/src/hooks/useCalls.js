import { useQuery } from '@tanstack/react-query'
import { fetchCallChanges, fetchCallSheet, fetchCallTrackRecord, fetchOpenCalls } from '../api/calls'

const TEN_MINUTES = 10 * 60 * 1000

/** A call sheet (latest when `date` is empty). Calls change once a day, so it is cached generously. */
export const useCallSheet = (date) => useQuery({
  queryKey: ['calls', 'sheet', date || 'latest'],
  queryFn: () => fetchCallSheet(date || undefined),
  staleTime: TEN_MINUTES,
  placeholderData: (previous) => previous,
})

export const useCallChanges = (date) => useQuery({
  queryKey: ['calls', 'changes', date || 'latest'],
  queryFn: () => fetchCallChanges(date || undefined),
  staleTime: TEN_MINUTES,
})

export const useTrackRecord = () => useQuery({
  queryKey: ['calls', 'track-record'],
  queryFn: fetchCallTrackRecord,
  staleTime: TEN_MINUTES,
})

/** Open BUY entries marked to the latest close (prices change once a day, after the nightly run). */
export const useOpenCalls = (spec) => useQuery({
  queryKey: ['calls', 'open', spec || 'published'],
  queryFn: () => fetchOpenCalls(spec || undefined),
  staleTime: TEN_MINUTES,
  placeholderData: (previous) => previous,
})
