import { useLayoutEffect, useRef } from 'react'

const DURATION_MS = 500

interface Place {
  owner: string
  x: number
  y: number
}

/**
 * 주인이 바뀐 칸을 전에 있던 자리에서 새 자리로 미끄러뜨림
 * 칸은 data-cell 과 data-owner 를 단 요소, 기준은 ref 를 단 요소 (position: relative)
 */
export function useGlide<T extends HTMLElement>() {
  const area = useRef<T>(null)
  const places = useRef(new Map<string, Place>())
  useLayoutEffect(() => {
    const next = new Map<string, Place>()
    const still = matchMedia('(prefers-reduced-motion: reduce)').matches
    for (const cell of area.current?.querySelectorAll<HTMLElement>('[data-cell]') ?? []) {
      const key = cell.dataset.cell ?? ''
      const place = { owner: cell.dataset.owner ?? '', x: cell.offsetLeft, y: cell.offsetTop }
      const before = places.current.get(key)
      if (before && before.owner !== place.owner && !still) {
        cell.animate(
          [{ transform: `translate(${before.x - place.x}px, ${before.y - place.y}px)` }, { transform: 'none' }],
          { duration: DURATION_MS, easing: 'ease-in-out' },
        )
      }
      next.set(key, place)
    }
    places.current = next
  })
  return area
}
