import type { Topic } from './types'

// 서버는 ns, ms, byte 숫자 그대로 - 표시 단위 결정은 여기서만

export function clockTime(epochMillis: number): string {
  const time = new Date(epochMillis)
  const two = (value: number) => String(value).padStart(2, '0')
  const three = (value: number) => String(value).padStart(3, '0')
  return two(time.getHours()) + ':' + two(time.getMinutes()) + ':' + two(time.getSeconds())
    + '.' + three(time.getMilliseconds())
}

export function duration(nanos: number): string {
  if (nanos < 1_000) return nanos + 'ns'
  if (nanos < 1_000_000) return (nanos / 1_000).toFixed(1) + 'µs'
  if (nanos < 1_000_000_000) return (nanos / 1_000_000).toFixed(2) + 'ms'
  return (nanos / 1_000_000_000).toFixed(2) + 's'
}

export function bytes(value: number): string {
  if (value < 1024) return value + 'B'
  if (value < 1024 * 1024) return (value / 1024).toFixed(1) + 'KB'
  return (value / (1024 * 1024)).toFixed(1) + 'MB'
}

export function messageCount(topic: Topic): number {
  return topic.partitions.reduce((sum, partition) => sum + partition.endOffset - partition.startOffset, 0)
}
