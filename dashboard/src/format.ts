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

/** 다른 브로커에만 있거나 뒤처진 파티션이 있으면 전체는 모름 - 이 브로커가 가진 것만 */
export function messageLabel(topics: Topic[]): string {
  const partitions = topics.flatMap((topic) => topic.partitions)
  const count = partitions.reduce((sum, partition) => sum + partition.endOffset - partition.startOffset, 0)
  const all = partitions.every((partition) => partition.synced)
  return all ? '메시지 ' + count.toLocaleString() : '이 브로커에 메시지 ' + count.toLocaleString()
}
