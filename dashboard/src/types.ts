// 서버 observe/DashboardJson 과 1:1

export interface Api {
  key: number
  name: string
  min: number
  max: number
}

export interface Broker {
  nodeId: number
  clusterId: string
  host: string
  port: number
  startedAt: number
  /** 보낼 때의 브로커 시각 */
  now: number
  apis: Api[]
}

/** 토픽 하나의 파티션 여러 개 */
export interface TopicPartitions {
  topic: string
  partitions: number[]
}

export interface BrokerNode {
  id: number
  host: string
  port: number
  /** 켜짐 · 맡은 것을 넘기는 중 · 꺼짐 */
  state: 'ON' | 'LEAVING' | 'OFF'
}

/** 브로커가 켜지고 꺼진 일과 그때 옮겨 간 리더 - 이름은 서버 cluster/ClusterHistory 와 같게 */
export interface Change {
  at: number
  kind: 'CONTROLLER' | 'JOINED' | 'LEAVING' | 'LEFT' | 'LOST' | 'LEADER' | 'RETURNED' | 'BEHIND' | 'CAUGHT_UP'
  /** 새 컨트롤러나 새 리더, 나머지는 바뀐 브로커 - 맡을 브로커가 없으면 null */
  broker: number | null
  /** 앞의 컨트롤러나 리더 - 없었거나 나머지 일이면 null */
  from: number | null
  /** 해당하는 파티션 */
  moved: TopicPartitions[]
}

export interface Partition {
  index: number
  /** 맡을 브로커가 없으면 -1 */
  leader: number
  epoch: number
  replicas: number[]
  /** 리더를 따라잡은 사본 */
  isr: number[]
  /** 화면을 보낸 브로커에 메시지가 있는지 - 없으면 아래 두 값은 0 */
  stored: boolean
  /** 그 메시지가 리더와 같은지 - 아니면 아래 두 값은 옛것 */
  synced: boolean
  /** 남아 있는 가장 오래된 메시지의 번호 */
  startOffset: number
  /** 다음 메시지가 받을 번호 */
  endOffset: number
}

export interface Topic {
  name: string
  id: string
  createdAt: number
  partitions: Partition[]
}

/** 접속 하나가 읽고 있는 파티션 */
export interface Read {
  topic: string
  partition: number
  /** 다음에 읽을 오프셋 - 그 앞까지는 받아 감 */
  offset: number
}

export interface Connection {
  id: number
  remote: string
  openedAt: number
  client: string
  software: string
  /** 이 접속으로 하트비트를 보내는 그룹 멤버의 번호 - 없으면 빈 문자열 */
  member: string
  requests: number
  reads: Read[]
}

export interface Member {
  id: string
  /** 고정 멤버의 이름 - 없으면 null */
  instanceId: string | null
  client: string
  host: string
  /** 이번 단계에서 할 일을 마침 - 참가를 모으는 중이면 참가, 나누는 중이면 배정 요청 */
  ready: boolean
  /** 소식 없이 버틸 수 있는 시간 */
  sessionTimeout: number
  /** 그때까지 소식이 없으면 빠지는 시각 - 응답을 기다리는 중이면 -1 */
  expiresAt: number
  assigned: TopicPartitions[]
}

/** 그룹이 저장한 읽은 위치 */
export interface Committed {
  topic: string
  partition: number
  /** 다음에 읽을 오프셋 */
  offset: number
}

/** 서버 group/Cause 의 이름 */
export type Cause = 'JOINED' | 'REJOINED' | 'LEFT' | 'EXPIRED' | 'UNSYNCED' | 'OVERSIZED' | 'UNSAVED'

export interface Group {
  id: string
  /** Kafka 가 부르는 이름 */
  state: string
  /** 이번 세대가 파티션을 나눈 방식 - 멤버가 없으면 빈 문자열 */
  protocol: string
  generation: number
  /** 파티션을 나누는 멤버의 번호 - 없으면 빈 문자열 */
  leader: string
  /** 마지막으로 다시 나누게 된 이유 - 없으면 null */
  cause: Cause | null
  /** 그 이유가 된 멤버의 번호 - 한 명이 아니면 null */
  causedBy: string | null
  /** 다른 멤버를 기다리는 마감 시각 - 기다리는 중이 아니면 -1 */
  waitUntil: number
  members: Member[]
  offsets: Committed[]
}

export interface State {
  requests: number
  /** 지금 일하는 컨트롤러 - 모르면 -1 */
  controller: number
  /** 번호순 - 한 대로 켰으면 하나 */
  brokers: BrokerNode[]
  /** 오래된 것부터 */
  changes: Change[]
  topics: Topic[]
  groups: Group[]
  connections: Connection[]
}

interface Base {
  seq: number
  at: number
  connection: number
}

export interface Opened extends Base {
  type: 'opened'
  remote: string
}

export interface Closed extends Base {
  type: 'closed'
  /** 서버가 닫은 이유 - 상대가 닫았으면 null */
  reason: string | null
}

export interface Exchange extends Base {
  type: 'exchange'
  apiKey: number
  api: string
  version: number
  correlationId: number
  client: string
  nanos: number
  requestSize: number
  responseSize: number
  error: string | null
  /** 응답 없이 접속을 닫은 이유 */
  problem: string | null
  /** 화면 목록의 줄 - 되풀이된 요청은 처음 것의 순번 */
  line: number
  /** 가만히 있는 소비자가 되풀이하는 요청이 몇 번째인지 - 새 소식이면 0 */
  repeats: number
  /** 읽히는 말로 옮긴 요청과 응답 */
  question: string
  answer: string
  /** 요청이 가리키는 그룹 - 없으면 null */
  group: string | null
  /** 요청이 가리키는 토픽 이름 - 앞의 20개까지 */
  topics: string[]
  /** 모든 토픽을 가리킴 - topics 는 비어 있음 */
  all: boolean
  refused: boolean
}

export type ServerEvent = Opened | Closed | Exchange

export interface WireField {
  depth: number
  name: string
  type: string
  start: number
  end: number
  /** 앞쪽 길이 표기 바이트 수 */
  prefix: number
  value: string | null
}

export interface WireMessage {
  size: number
  hex: string
  headerEnd: number
  problem: string | null
  fields: WireField[]
}

export interface WireData {
  seq: number
  request: WireMessage
  response: WireMessage | null
}
