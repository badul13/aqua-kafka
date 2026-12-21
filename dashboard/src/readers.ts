import type { Connection } from './types'

/** 파티션 하나를 읽고 있는 접속 */
export interface Reader {
  connection: number
  client: string
  /** 다음에 읽을 오프셋 */
  offset: number
}

/** 토픽 이름 → 파티션 번호 → 읽고 있는 접속들, 접속한 순서 */
export type Readers = Map<string, Map<number, Reader[]>>

export function toReaders(connections: Connection[]): Readers {
  const readers: Readers = new Map()
  for (const { id, client, reads } of connections) {
    for (const { topic, partition, offset } of reads) {
      let partitions = readers.get(topic)
      if (!partitions) readers.set(topic, (partitions = new Map()))
      const reader = { connection: id, client, offset }
      const others = partitions.get(partition)
      if (others) others.push(reader)
      else partitions.set(partition, [reader])
    }
  }
  return readers
}
