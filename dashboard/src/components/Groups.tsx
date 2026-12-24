import { memo, useState } from 'react'
import { groupKey, memberLabel, memberName, sharesOf } from '../readers'
import type { Readers, Share } from '../readers'
import type { Cause, Connection, Group, Member } from '../types'
import { useGlide } from '../useGlide'
import { useNow } from '../useNow'

/** 먼저 보이는 그룹 수 */
const SHOWN = 4
/** 그룹마다 먼저 보이는 멤버 수 */
const SHOWN_MEMBERS = 8
/** 멤버마다 보이는 파티션 수 */
const SHOWN_CELLS = 16
const TICK_MS = 500

const STATES: Record<string, string> = {
  Empty: '멤버 없음',
  PreparingRebalance: '참가 모으는 중',
  CompletingRebalance: '파티션 나누는 중',
  Stable: '배정 완료',
}

/** 멤버 이름 뒤에 붙는 말 */
const CAUSES: Record<Cause, string> = {
  JOINED: '참가',
  REJOINED: '재참가',
  LEFT: '탈퇴',
  EXPIRED: '연결 끊김',
  UNSYNCED: '배정 시간 초과',
  OVERSIZED: '최대 멤버 수 초과',
  UNSAVED: '배정 저장 실패',
}

/** 컨슈머 그룹 - 멤버마다 맡은 파티션, 다시 나누는 동안의 단계와 이유 */
export const Groups = memo(function Groups({
  groups,
  readers,
  connections,
  colors,
  clockLead,
  onHover,
}: {
  groups: Group[]
  readers: Readers
  connections: Connection[]
  colors: Map<string, string>
  clockLead: number
  onHover: (group: string | null) => void
}) {
  /** 브로커 시계 기준 */
  const now = useNow(TICK_MS) + clockLead
  const [open, setOpen] = useState(false)
  // 멤버가 있는 그룹 먼저
  const ordered = [...groups].sort(
    (a, b) => Number(b.members.length > 0) - Number(a.members.length > 0) || (a.id < b.id ? -1 : 1),
  )
  const shown = open ? ordered : ordered.slice(0, SHOWN)
  const online = new Set(connections.map((connection) => connection.member))
  return (
    <>
      {shown.map((group) => (
        <GroupView
          key={group.id}
          group={group}
          readers={readers}
          online={online}
          colors={colors}
          now={now}
          onHover={onHover}
        />
      ))}
      {shown.length < ordered.length && (
        <button type="button" className="more" onClick={() => setOpen(true)}>
          나머지 그룹 {(ordered.length - shown.length).toLocaleString()}개
        </button>
      )}
    </>
  )
})

function GroupView({
  group,
  readers,
  online,
  colors,
  now,
  onHover,
}: {
  group: Group
  readers: Readers
  /** 접속이 열려 있는 멤버의 번호 */
  online: Set<string>
  colors: Map<string, string>
  now: number
  onHover: (group: string | null) => void
}) {
  const area = useGlide<HTMLElement>()
  const [open, setOpen] = useState(false)
  const moving = group.waitUntil >= 0
  const cells = sharesOf(group).map((share) => {
    const own = readers.get(share.topic)?.get(share.partition)?.find((reader) => reader.key === groupKey(group))
    return { ...share, left: own?.left ?? null }
  })
  const members = open ? inOrder(group.members) : inOrder(group.members).slice(0, SHOWN_MEMBERS)
  const rows: { member: Member | null; cells: Cell[] }[] = members.map((member) => ({
    member,
    cells: cells.filter((cell) => cell.owner === member),
  }))
  const unowned = cells.filter((cell) => !cell.owner)
  if (unowned.length > 0) rows.push({ member: null, cells: unowned })
  return (
    <section
      className={'group' + (moving ? ' moving' : '')}
      data-group={group.id}
      ref={area}
      onMouseEnter={() => onHover(group.id)}
      onMouseLeave={() => onHover(null)}
    >
      <header>
        <h3 title={group.id}>{group.id || '빈 이름'}</h3>
        <span className="state">
          {group.state}
          <span className="note">
            {STATES[group.state]}
            {moving && ' ' + group.members.filter((member) => member.ready).length + '/' + group.members.length}
            {group.state === 'Stable' && ' · ' + group.protocol + ' 방식'}
          </span>
        </span>
        <span className="note generation">세대 {group.generation.toLocaleString()}</span>
      </header>
      <p className="reason">{reason(group, now)}</p>
      <ul>
        {rows.map(({ member, cells }) => (
          <li key={member?.id ?? 'unowned'} className={member ? undefined : 'unowned'}>
            {member ? <Name group={group} member={member} /> : <span className="member">맡은 멤버 없음</span>}
            <span className="cells">
              {cells.slice(0, SHOWN_CELLS).map(({ topic, partition }) => (
                <i
                  key={topic + partition}
                  data-cell={topic + '/' + partition}
                  data-owner={member?.id ?? ''}
                  title={topic + ' 파티션 ' + partition}
                  style={{ '--line': colors.get(topic) } as React.CSSProperties}
                >
                  {partition}
                </i>
              ))}
              {cells.length > SHOWN_CELLS && <span className="note">+{cells.length - SHOWN_CELLS}</span>}
            </span>
            {member ? <Status group={group} member={member} cells={cells} online={online} now={now} /> : <Left cells={cells} />}
          </li>
        ))}
      </ul>
      {members.length < group.members.length && (
        <button type="button" className="more" onClick={() => setOpen(true)}>
          나머지 멤버 {(group.members.length - members.length).toLocaleString()}명
        </button>
      )}
    </section>
  )
}

/** 들어온 순서 - 접히는 멤버가 생기면 파티션을 맡은 멤버부터 */
function inOrder(members: Member[]): Member[] {
  if (members.length <= SHOWN_MEMBERS) return members
  const idle = (member: Member) => Number(member.assigned.every((one) => one.partitions.length === 0))
  return [...members].sort((a, b) => idle(a) - idle(b))
}

function Name({ group, member }: { group: Group; member: Member }) {
  const { name, tail } = memberLabel(member.id, group)
  return (
    <span className="member" title={member.id + ' · ' + member.host.replace('/', '')}>
      <span className="member-name">{name}</span>
      {tail && <span className="tail">{tail}</span>}
      {member.id === group.leader && <span className="note">리더</span>}
      {member.instanceId !== null && <span className="note">고정</span>}
    </span>
  )
}

interface Cell extends Share {
  /** 안 읽은 메시지 수 - 이 브로커가 모르면 null */
  left: number | null
}

/** 마지막으로 다시 나눈 이유 - 나누는 중이면 기다리는 시간까지 */
function reason(group: Group, now: number): string {
  const cause = group.cause && (group.causedBy ? memberName(group.causedBy, group) + ' ' : '') + CAUSES[group.cause]
  if (group.waitUntil < 0) return cause ? '마지막 변경 · ' + cause : ''
  return (cause ? cause + ' · ' : '') + '최대 ' + remaining(group.waitUntil - now) + ' 대기'
}

/** 멤버 줄의 오른쪽 끝 - 끊긴 멤버는 빠질 때까지 남은 시간, 나누는 중이면 할 일을 마쳤는지 */
function Status({
  group,
  member,
  cells,
  online,
  now,
}: {
  group: Group
  member: Member
  cells: Cell[]
  online: Set<string>
  now: number
}) {
  const left = member.expiresAt - now
  // 하트비트는 세션 시간의 1/3 안에 옴 - 절반이 지나면 접속이 열려 있어도 이상
  if (member.expiresAt >= 0 && (!online.has(member.id) || left < member.sessionTimeout / 2)) {
    return (
      <span className="left lost">
        {online.has(member.id) ? '소식 없음' : '접속 끊김'} · {remaining(left)} 뒤 제외
      </span>
    )
  }
  if (group.state === 'PreparingRebalance') return <span className="left">{member.ready ? '참가함' : '재참가 대기'}</span>
  if (group.state === 'CompletingRebalance') return <span className="left">{member.ready ? '배정 받음' : '배정 대기'}</span>
  return <Left cells={cells} />
}

function Left({ cells }: { cells: Cell[] }) {
  const left = cells.reduce((sum, cell) => sum + (cell.left ?? 0), 0)
  if (cells.length === 0) return <span className="left">맡은 파티션 없음</span>
  if (left === 0 && cells.some((cell) => cell.left === null)) return <span className="left">남은 수 모름</span>
  return (
    <span className={'left' + (left > 0 ? ' behind' : '')}>{left > 0 ? left.toLocaleString() + '건 남음' : '모두 읽음'}</span>
  )
}

function remaining(ms: number): string {
  const seconds = Math.max(0, Math.ceil(ms / 1000))
  return seconds < 120 ? seconds + '초' : Math.round(seconds / 60).toLocaleString() + '분'
}
