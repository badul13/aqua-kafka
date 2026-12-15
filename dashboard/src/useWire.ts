import { useEffect, useState } from 'react'
import type { WireData } from './types'

/** 고른 요청의 바이트 - 받는 동안은 직전 것 유지, 보관분에서 밀려났으면 'gone' */
export function useWire(seq: number | null, startedAt: number | undefined): WireData | 'gone' | null {
  const [wire, setWire] = useState<WireData | 'gone' | null>(null)

  useEffect(() => {
    if (seq === null) return
    const abort = new AbortController()
    fetch('/api/exchange/' + seq, { signal: abort.signal })
      .then((response) => (response.ok ? response.json() : 'gone'))
      .then(setWire)
      .catch(() => {
        // 다른 요청 선택 또는 서버 종료 - 연결 상태는 맨 위 줄에 표시
      })
    return () => abort.abort()
  }, [seq, startedAt])

  return seq === null ? null : wire
}
