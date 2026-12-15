import { useEffect, useRef, useState } from 'react'

/** 너무 자주 바뀌는 값을 ms 간격으로만 - 요청이 쏟아져도 읽을 수 있게, 마지막 값은 반드시 반영 */
export function useThrottled<T>(value: T, ms: number): T {
  const [shown, setShown] = useState(value)
  const changedAt = useRef(0)

  useEffect(() => {
    const wait = Math.max(0, changedAt.current + ms - Date.now())
    const timer = setTimeout(() => {
      changedAt.current = Date.now()
      setShown(value)
    }, wait)
    return () => clearTimeout(timer)
  }, [value, ms])

  return shown
}
