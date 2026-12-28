import type { Connection, Group, Member, Read, Topic } from './types'

/** 파티션 하나를 읽는 쪽 - 그룹은 맡은 멤버가 바뀌어도 같은 줄 */
export interface Reader {
  key: string
  /** 읽는 소비자 - 맡은 멤버가 없으면 그룹 이름 */
  name: string
  /** 이름이 같은 멤버를 가르는 번호 끝자리 - 없으면 빈 문자열 */
  tail: string
  /** 다음에 읽을 오프셋 - 지금 읽는 접속이 없으면 null */
  offset: number | null
  /** 그룹이 저장한 위치 - 저장한 적 없으면 null */
  saved: number | null
  /** 안 읽은 메시지 수 - 리더의 끝을 모르면 null */
  left: number | null
}

/** 토픽 이름 → 파티션 번호 → 읽는 쪽들, 그룹이 먼저 */
export type Readers = Map<string, Map<number, Reader[]>>

/** 멤버 번호 끝의 UUID 와 그 앞 '-' */
const UUID_LENGTH = 37

/** 멤버 번호 앞의 이름 - 고정 멤버면 정해 둔 이름, 아니면 클라이언트 이름 */
function prefix(memberId: string): string {
  return memberId.slice(0, -UUID_LENGTH)
}

/** 화면에 쓰는 멤버 이름 - 이름이 같은 멤버가 있을 때만 번호 끝자리까지 */
export function memberLabel(id: string, group: Group): { name: string; tail: string } {
  const others = [...group.members.map((member) => member.id), group.causedBy ?? '']
  const alike = others.some((other) => other !== id && other !== '' && prefix(other) === prefix(id))
  return { name: prefix(id) || '이름 없는 멤버', tail: alike ? '#' + id.slice(-4) : '' }
}

export function memberName(id: string, group: Group): string {
  const { name, tail } = memberLabel(id, group)
  return tail ? name + ' ' + tail : name
}

/** 그룹이 맡았거나 위치를 저장한 파티션 하나 */
export interface Share {
  topic: string
  partition: number
  /** 맡은 멤버 - 없으면 null */
  owner: Member | null
  /** 저장한 위치 - 없으면 null */
  saved: number | null
}

/** 토픽 이름과 번호 순서 */
export function sharesOf(group: Group): Share[] {
  const shares = new Map<string, Share>()
  const of = (topic: string, partition: number) => {
    const key = topic + '/' + partition
    const share = shares.get(key) ?? { topic, partition, owner: null, saved: null }
    shares.set(key, share)
    return share
  }
  for (const { topic, partition, offset } of group.offsets) of(topic, partition).saved = offset
  for (const member of group.members) {
    for (const { topic, partitions } of member.assigned) {
      for (const partition of partitions) of(topic, partition).owner = member
    }
  }
  return [...shares.values()].sort((a, b) =>
    a.topic === b.topic ? a.partition - b.partition : a.topic < b.topic ? -1 : 1,
  )
}

export const groupKey = (group: Group) => 'group ' + group.id

/** @param nodeId 화면을 보낸 브로커 - 모르면 undefined */
export function toReaders(
  topics: Topic[],
  groups: Group[],
  connections: Connection[],
  nodeId: number | undefined,
): Readers {
  const readers: Readers = new Map(topics.map((topic) => [topic.name, new Map()]))
  const logs = new Map(topics.map((topic) => [topic.name, topic.partitions]))
  const add = (topic: string, partition: number, reader: Omit<Reader, 'left'>) => {
    const log = logs.get(topic)?.[partition]
    const partitions = readers.get(topic)
    if (!log || !partitions) return
    const from = Math.max(reader.offset ?? reader.saved ?? 0, log.startOffset)
    const all = partitions.get(partition) ?? []
    all.push({ ...reader, left: log.synced ? Math.max(0, log.endOffset - from) : null })
    partitions.set(partition, all)
  }

  /** 파티션마다 읽고 있는 접속들 - 그룹 줄에 나온 것부터 빼 감 */
  const reading = new Map<string, Reading[]>()
  for (const connection of connections) {
    for (const read of connection.reads) {
      // 리더가 넘어간 파티션 - 읽던 자리가 잠시 남아 있음
      if (logs.get(read.topic)?.[read.partition]?.leader !== nodeId) continue
      const key = read.topic + '/' + read.partition
      reading.set(key, [...(reading.get(key) ?? []), { connection, read }])
    }
  }
  for (const group of groups) {
    const clients = group.members.map((member) => member.client)
    for (const { topic, partition, owner, saved } of sharesOf(group)) {
      const key = topic + '/' + partition
      const [read, others] = split(reading.get(key) ?? [], owner, clients)
      reading.set(key, others)
      add(topic, partition, {
        key: groupKey(group),
        ...(owner ? memberLabel(owner.id, group) : { name: group.id || '빈 이름', tail: '' }),
        offset: read?.offset ?? null,
        saved,
      })
    }
  }
  for (const { connection, read } of [...reading.values()].flat()) {
    add(read.topic, read.partition, {
      key: String(connection.id),
      name: connection.client || '이름 없는 접속',
      tail: '',
      offset: read.offset,
      saved: null,
    })
  }
  return readers
}

interface Reading {
  connection: Connection
  read: Read
}

/**
 * 파티션 하나를 읽는 접속들을 맡은 멤버의 것과 그룹 밖의 것으로
 * 담당이 바뀐 직후에는 이전 담당의 읽기도 잠시 남음 - 어느 쪽에도 넣지 않음
 *
 * @param clients 그룹 멤버들의 클라이언트 이름
 */
function split(readings: Reading[], owner: Member | null, clients: string[]): [Read | null, Reading[]] {
  const own = readings.filter(({ connection }) => connection.client === owner?.client)
  // 이름이 같은 멤버끼리는 앞선 쪽이 지금 담당
  const read = own.reduce<Read | null>((ahead, { read }) => (ahead && ahead.offset >= read.offset ? ahead : read), null)
  // 이름이 같은 멤버가 더 없으면 그룹 밖에서 따로 읽는 소비자
  const alone = clients.filter((client) => client === owner?.client).length === 1
  const others = readings.filter(
    (one) => one.read !== read && (!clients.includes(one.connection.client) || (alone && own.includes(one))),
  )
  return [read, others]
}
