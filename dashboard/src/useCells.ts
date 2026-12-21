import { useCallback, useState } from 'react'

/** 메시지 한 칸의 폭 - index.css 의 --cell 과 같게 */
export const CELL = 12

/** 줄 하나에 들어가는 칸 수 - ref 를 단 요소의 폭 기준 */
export function useCells(): [number, (element: HTMLElement) => () => void] {
  const [cells, setCells] = useState(0)
  const ref = useCallback((element: HTMLElement) => {
    const resize = new ResizeObserver(() => setCells(Math.floor(element.clientWidth / CELL)))
    resize.observe(element)
    return () => resize.disconnect()
  }, [])
  return [cells, ref]
}

/**
 * 줄의 맨 왼쪽 칸이 될 오프셋
 * 다 차면 절반씩 넘김 - 한 칸씩 밀면 늘 꽉 찬 줄이라 쌓이는 게 안 보임
 */
export function firstCell(start: number, end: number, cells: number): number {
  if (cells < 2 || end - start < cells) return start
  const half = Math.floor(cells / 2)
  return start + (Math.floor((end - start - cells) / half) + 1) * half
}
