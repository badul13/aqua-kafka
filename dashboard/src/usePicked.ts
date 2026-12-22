import { useCallback, useEffect, useMemo, useState } from 'react'
import { isQuiet, targetOf } from './talks'
import type { Exchange, ServerEvent } from './types'
import { useThrottled } from './useThrottled'

/** 최신 요청을 따라갈 때 화면을 바꾸는 최소 간격 */
const FOLLOW_MS = 1_000

/**
 * 가운데에 펼칠 요청 - 고르기 전에는 최신을 따라감
 *
 * @param events 지금까지 온 것
 * @param seen   그중 목록에 보이는 것
 */
export function usePicked(events: ServerEvent[], seen: ServerEvent[], startedAt: number | undefined) {
  const [choice, setChoice] = useState<{ exchange: Exchange; startedAt: number | undefined } | null>(null)
  // 브로커가 재시작하면 순번도 처음부터 - 예전에 고른 것은 무효
  const chosen = choice && choice.startedAt === startedAt ? choice.exchange : null
  const latest = useMemo(
    () => seen.findLast((event): event is Exchange => event.type === 'exchange' && !isQuiet(event)) ?? null,
    [seen],
  )
  const followed = useThrottled(latest, FOLLOW_MS)

  const pick = useCallback(
    (line: number) => {
      const exchange = events.find((event): event is Exchange => event.type === 'exchange' && event.line === line)
      if (exchange) setChoice({ exchange, startedAt })
    },
    [events, startedAt, setChoice],
  )
  const follow = useCallback(() => setChoice(null), [setChoice])
  useKeys(pick, follow)
  useReveal(chosen)

  return { shown: chosen ?? (latest && followed), following: !chosen, pick, follow }
}

/** ↑↓ - 위아래 요청, Esc - 최신 요청으로 */
function useKeys(pick: (line: number) => void, follow: () => void) {
  useEffect(() => {
    const onKey = (event: KeyboardEvent) => {
      if (event.ctrlKey || event.altKey || event.metaKey) return
      if (event.key === 'Escape') {
        follow()
      } else if (event.key === 'ArrowUp' || event.key === 'ArrowDown') {
        event.preventDefault()
        const rows = [...document.querySelectorAll<HTMLElement>('.turn')]
        const now = rows.findIndex((row) => row.classList.contains('on'))
        const next = rows[now + (event.key === 'ArrowUp' ? -1 : 1)]
        if (next) pick(Number(next.dataset.line))
      } else {
        return
      }
      // 마우스로 눌렀던 줄에 초점 테두리가 남지 않게
      if (document.activeElement instanceof HTMLElement) document.activeElement.blur()
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [pick, follow])
}

/** 직접 고른 요청과 그 대상이 보이게 - 최신을 따라갈 때는 보던 자리 유지 */
function useReveal(chosen: Exchange | null) {
  useEffect(() => {
    if (!chosen) return
    const target = targetOf(chosen)
    if (target) reveal(`[data-${target.topic ? 'topic' : 'group'}="${CSS.escape(target.name)}"]`)
    reveal('.turn.on')
  }, [chosen])
}

function reveal(selector: string) {
  document.querySelector(selector)?.scrollIntoView({ block: 'nearest' })
}
