import { useMemo } from 'react'
import { inOrder, lineColors, OFFSETS_TOPIC } from './colors'
import { Clients } from './components/Clients'
import { Groups } from './components/Groups'
import { Inside } from './components/Inside'
import { Links } from './components/Links'
import type { Target } from './components/Links'
import { Topics } from './components/Topics'
import { messageCount } from './format'
import { toReaders } from './readers'
import { toTalks } from './talks'
import type { Connection, Exchange, Group, Topic } from './types'
import { useHeld } from './useHeld'
import { usePicked } from './usePicked'
import { useRelated } from './useRelated'
import { useStream } from './useStream'

const STATUS_LABELS = { connecting: '연결 중', live: '실행 중', offline: '연결 끊김' } as const

const NO_TOPICS: Topic[] = []
const NO_GROUPS: Group[] = []
const NO_CONNECTIONS: Connection[] = []

/** 요청이 건드린 그룹과 토픽 */
function targets(exchange: Exchange, topics: Topic[], colors: Map<string, string>): Target[] {
  const names = exchange.all ? topics.map((topic) => topic.name) : exchange.topics
  const touched = names.map((name): Target => ({ kind: 'topic', name, color: colors.get(name) }))
  return exchange.group === null ? touched : [{ kind: 'group', name: exchange.group, color: 'var(--ink)' }, ...touched]
}

/** 왼쪽 클라이언트 → 가운데 브로커 안쪽 → 오른쪽 그룹과 토픽 */
export default function App() {
  const { status, broker, state, events, clockLead } = useStream()
  const connections = state?.connections ?? NO_CONNECTIONS
  const groups = state?.groups ?? NO_GROUPS
  const topics = useMemo(() => inOrder(state?.topics ?? NO_TOPICS), [state?.topics])
  const colors = useMemo(() => lineColors(topics), [topics])
  const readers = useMemo(() => toReaders(topics, groups, connections), [topics, groups, connections])

  const { seen, waiting, hold } = useHeld(events, connections, broker?.startedAt)
  const talks = useMemo(() => toTalks(seen.events, seen.connections), [seen.events, seen.connections])
  const { shown, following, pick, follow } = usePicked(events, seen.events, broker?.startedAt)
  const { related, onTopic, onGroup } = useRelated(talks)
  const address = broker ? broker.host + ':' + broker.port : '127.0.0.1:9092'

  return (
    <div className={'app ' + status}>
      <header className="heads">
        <div className="head clients-head">
          <h2>클라이언트</h2>
          <span className="note">
            접속 {connections.length.toLocaleString()} · 요청 {(state?.requests ?? 0).toLocaleString()}
          </span>
          {waiting > 0 && <span className="waiting">고정 중 · 새 소식 {waiting}건</span>}
        </div>
        <div className="head broker-head">
          <h2>브로커 {broker?.nodeId}</h2>
          <span className="note">{broker && address}</span>
          <span className="status">{STATUS_LABELS[status]}</span>
        </div>
        <div className="head topics-head">
          {groups.length > 0 ? <GroupsHead groups={groups} /> : <TopicsHead topics={topics} />}
        </div>
      </header>

      <main className="stage">
        <div className="clients scroll" {...hold}>
          <Clients talks={talks} colors={colors} picked={shown?.line ?? null} related={related} onPick={pick} />
          {talks.length === 0 && <p className="none">접속한 클라이언트 없음</p>}
        </div>
        <div className="broker" {...hold}>
          {shown ? (
            <Inside exchange={shown} broker={broker} following={following} onFollow={follow} />
          ) : (
            <div className="waiting-first">
              <h1>첫 요청 대기 중</h1>
              <code>kcat -b {address} -L</code>
            </div>
          )}
        </div>
        <div className="topics scroll">
          {groups.length > 0 && (
            <>
              <div className="head stacked">
                <GroupsHead groups={groups} />
              </div>
              <Groups
                groups={groups}
                readers={readers}
                connections={connections}
                colors={colors}
                clockLead={clockLead}
                onHover={onGroup}
              />
            </>
          )}
          <div className={'head' + (groups.length > 0 ? '' : ' stacked')}>
            <TopicsHead topics={topics} />
          </div>
          <Topics topics={topics} readers={readers} colors={colors} onHover={onTopic} />
          {topics.length === 0 && <p className="none">토픽 없음</p>}
        </div>
        {shown && <Links seq={shown.seq} targets={targets(shown, topics, colors)} />}
      </main>
    </div>
  )
}

function GroupsHead({ groups }: { groups: Group[] }) {
  const members = groups.reduce((sum, group) => sum + group.members.length, 0)
  return (
    <>
      <h2>컨슈머 그룹</h2>
      <span className="note">
        그룹 {groups.length.toLocaleString()} · 멤버 {members.toLocaleString()}
      </span>
    </>
  )
}

/** 브로커가 만든 내부 토픽은 빼고 셈 */
function TopicsHead({ topics }: { topics: Topic[] }) {
  const own = topics.filter((topic) => topic.name !== OFFSETS_TOPIC)
  const partitions = own.reduce((sum, topic) => sum + topic.partitions.length, 0)
  const messages = own.reduce((sum, topic) => sum + messageCount(topic), 0)
  return (
    <>
      <h2>토픽</h2>
      <span className="note">
        토픽 {own.length.toLocaleString()} · 파티션 {partitions.toLocaleString()} · 메시지 {messages.toLocaleString()}
      </span>
    </>
  )
}
