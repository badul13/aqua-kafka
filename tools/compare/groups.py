"""
컨슈머 그룹 - 같은 순서의 요청을 진짜 Kafka 와 aqua-kafka 에 보내고 응답 비교, 실행은 run.sh

브로커가 정하는 멤버 번호는 참가한 순서대로 이름을 붙여 비교
시나리오마다 다른 그룹을 쓰므로 여러 개를 동시에 실행 - 두 브로커에도 같은 시나리오를 동시에

비교 제외 - 트랜잭션 담당 브로커(aqua-kafka 에 없는 기능), 그룹 여러 개와 멤버를 나열하는 순서
"""
import re
import struct
import time
import traceback
import uuid
from concurrent.futures import ThreadPoolExecutor, wait
from itertools import zip_longest

import client
from client import *

MEMBER = re.compile(r'(.*)-[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}')
#: run.sh 가 두 브로커에 똑같이 정한 값
MAX_SIZE = 4
#: 없는 토픽의 번호
UNKNOWN = uuid.UUID(int=5).bytes


class Side:
    """시나리오 하나를 브로커 하나에서 진행하며 응답을 모음"""

    def __init__(self, port):
        self.port, self.names, self.log = port, {}, []
        self.pool = ThreadPoolExecutor(8)
        #: 다른 멤버를 기다리는 요청의 한도
        self.patience = 15

    def named(self, x):
        if isinstance(x, dict):
            if 'GroupState' in x and 'Members' in x:
                x = dict(x, Members=sorted(x['Members'], key=lambda m: (
                    m.get('GroupInstanceId') or '', m['ClientId'], m['MemberAssignment'])))
            found = {k: self.named(v) for k, v in x.items()}
            # 참가 응답과 그룹 조회의 순서는 브로커마다 다름 - 탈퇴 응답은 요청한 순서
            if 'Members' in found and ('GenerationId' in found or 'GroupState' in found):
                found['Members'].sort(key=lambda m: m['MemberId'])
            if any('GroupState' in g for g in found.get('Groups') or []):
                found['Groups'].sort(key=lambda g: g['GroupId'])
            return found
        if isinstance(x, list):
            return [self.named(i) for i in x]
        if isinstance(x, str) and MEMBER.fullmatch(x):
            return self.names.setdefault(x, f'{MEMBER.fullmatch(x)[1]}#{len(self.names) + 1}')
        return x

    def note(self, label, value):
        self.log.append((label, value))
        return value

    def result(self):
        """멤버 목록의 순서는 브로커마다 다르므로 이름은 각자 받은 번호부터"""
        for _, value in self.log:
            if isinstance(value, dict) and 'GenerationId' in value:
                self.named(value['MemberId'])
        return [(label, mask(self.named(value))) for label, value in self.log]

    def call(self, label, api, v, wait=5, **fields):
        return self.note(f'{api} v{v} {label}', call(self.port, api, v, fields, wait))

    def later(self, label, api, v, client='cmp', **fields):
        """다른 멤버를 기다릴 수 있는 요청 - take 로 결과"""
        future = self.pool.submit(call, self.port, api, v, fields, self.patience, client)
        # 여럿이 참가하는 순서를 양쪽이 같게
        wait([future], 0.15)
        return f'{api} v{v} {label}', future

    def take(self, pending):
        label, future = pending
        return self.note(label, future.result())

    def waiting(self, label, pending):
        time.sleep(0.05)
        self.note(label + ' - 대기 중', not pending[1].done())


def subscription(*topics):
    return struct.pack('>hi', 0, len(topics)) + b''.join(
        struct.pack('>h', len(t)) + t.encode() for t in topics) + struct.pack('>i', -1)


def assignment(topic, *partitions):
    return struct.pack('>hih', 0, 1, len(topic)) + topic.encode() + struct.pack('>i', len(partitions)) + b''.join(
        struct.pack('>i', p) for p in partitions) + struct.pack('>i', -1)


class Member:
    """JoinGroup 버전에 맞는 다른 요청의 버전까지 고름"""

    def __init__(self, side, group, v, topic, instance=None, session=20000, rebalance=20000, protocols=('range',),
                 client='cmp'):
        self.side, self.group, self.v, self.topic, self.client = side, group, v, topic, client
        self.instance, self.session, self.rebalance, self.protocols = instance, session, rebalance, protocols
        self.id, self.generation = '', -1

    def ask(self, label, **changes):
        fields = dict(GroupId=self.group, SessionTimeoutMs=self.session, RebalanceTimeoutMs=self.rebalance,
                      MemberId=self.id, GroupInstanceId=self.instance, ProtocolType='consumer',
                      Protocols=[dict(Name=p, Metadata=subscription(self.topic)) for p in self.protocols], Reason='시험')
        return self.side.later(label, 'JoinGroup', self.v, self.client, **{**fields, **changes})

    def join(self, label, **changes):
        """번호부터 받는 버전이면 받은 번호로 한 번 더"""
        pending = self.ask(label, **changes)
        if self.v >= 4 and not self.id and not self.instance:
            self.id = self.side.take(pending)['MemberId']
            pending = self.ask(label + ' 번호로', **changes)
        return pending

    def joined(self, pending):
        response = self.side.take(pending)
        self.id, self.generation = response['MemberId'], response['GenerationId']
        return response

    def sync(self, label, assignments=(), **changes):
        v = min(self.v, 5)
        fields = dict(GroupId=self.group, GenerationId=self.generation, MemberId=self.id,
                      GroupInstanceId=self.instance, ProtocolType='consumer', ProtocolName=self.protocols[0],
                      Assignments=[dict(MemberId=m.id, Assignment=a) for m, a in assignments])
        return self.side.later(label, 'SyncGroup', v, **{**fields, **changes})

    def synced(self, label, *assignments, **changes):
        return self.side.take(self.sync(label, assignments, **changes))

    def heartbeat(self, label, **changes):
        fields = dict(GroupId=self.group, GenerationId=self.generation, MemberId=self.id, GroupInstanceId=self.instance)
        return self.side.call(label, 'Heartbeat', min(self.v, 4), **{**fields, **changes})

    def leave(self, label, **changes):
        v = min(self.v, 5)
        fields = dict(GroupId=self.group, MemberId=self.id,
                      Members=[dict(MemberId=self.id, GroupInstanceId=self.instance, Reason='끝')])
        return self.side.call(label, 'LeaveGroup', v, **{**fields, **changes})

    def commit(self, label, offset, **changes):
        fields = dict(GenerationIdOrMemberEpoch=self.generation, MemberId=self.id, GroupInstanceId=self.instance)
        return commit(self.side, label, min(max(self.v, 2), 9), self.group,
                      dict(Name=self.topic, Partitions=[committed(0, offset)]), **{**fields, **changes})


def describe(s, label, group, v=6):
    return s.call(label, 'DescribeGroups', v, Groups=[group], IncludeAuthorizedOperations=True)


def committed(partition, offset, meta='', epoch=-1):
    """커밋할 파티션 하나"""
    return dict(PartitionIndex=partition, CommittedOffset=offset, CommittedMetadata=meta, CommittedLeaderEpoch=epoch)


def commit(s, label, v, group, *topics, **changes):
    """따로 정하지 않으면 멤버 없이"""
    fields = dict(GroupId=group, GenerationIdOrMemberEpoch=-1, Topics=topics)
    return s.call(label, 'OffsetCommit', v, **{**fields, **changes})


def stored(s, label, *groups):
    """그룹마다 저장된 위치 전부"""
    response = call(s.port, 'OffsetFetch', 9, dict(Groups=[dict(GroupId=group, Topics=None) for group in groups]))
    sort_offsets(response['Groups'])
    return s.note(label, response)


def sort_offsets(groups):
    """전부 조회 - 토픽과 파티션 순서는 브로커마다 다름"""
    for group in groups:
        group['Topics'].sort(key=lambda topic: topic.get('Name', ''))
        for topic in group['Topics']:
            topic['Partitions'].sort(key=lambda p: p['PartitionIndex'])


def forget(s, label, group, *topics):
    """오프셋 삭제 - 토픽마다 이름과 파티션 번호들"""
    return s.call(label, 'OffsetDelete', 0, GroupId=group, Topics=[
        dict(Name=name, Partitions=[dict(PartitionIndex=i) for i in partitions]) for name, partitions in topics])


def refused_joins(s, v):
    g, t = T(f'refused{v}'), T('g')
    m = Member(s, g, v, t)
    s.take(m.ask('빈 그룹 이름', GroupId=''))
    s.take(m.ask('빈 그룹 이름과 번호', GroupId='', MemberId='who'))
    for ms in (0, 99, 1800001, -1):
        s.take(m.ask(f'세션 시간 {ms}', SessionTimeoutMs=ms))
    s.take(m.ask('없는 그룹에 번호로', MemberId='nobody'))
    describe(s, '아직 없는 그룹', g)
    s.take(m.ask('빈 종류', ProtocolType=''))
    describe(s, '거절된 참가 뒤', g)
    s.take(m.ask('빈 방식 목록', Protocols=[]))
    s.take(m.ask('빈 그룹에 모르는 번호', MemberId='nobody'))
    first = m.join('첫 멤버')
    m.joined(first)
    s.take(m.ask('다른 종류', ProtocolType='connect', MemberId=''))
    s.take(m.ask('다른 방식', Protocols=[dict(Name='sticky', Metadata=b'x')], MemberId=''))
    s.take(m.ask('빈 방식 목록 - 멤버', Protocols=[]))
    s.take(m.ask('모르는 번호', MemberId='nobody'))
    if v >= 5:
        s.take(m.ask('멤버인데 모르는 고정 이름', GroupInstanceId='I'))
        # 번호만 받은 클라이언트가 고정 이름을 달고 옴
        got = s.take(m.ask('번호만', MemberId=''))
        s.take(m.ask('번호만 받고 고정 이름으로', MemberId=got['MemberId'], GroupInstanceId='I'))
    m.leave('끝')


def alone(s, v):
    g, t = T(f'alone{v}'), T('g')
    m = Member(s, g, v, t)
    m.joined(m.join('첫 참가'))
    describe(s, '배정 전', g, min(v, 6))
    m.heartbeat('배정 전')
    m.commit('배정 전 커밋', 3)
    s.take(m.ask('배정 전 같은 참가'))
    m.synced('다음 세대 번호', GenerationId=m.generation + 1)
    m.synced('모르는 멤버', MemberId='nobody')
    m.synced('없는 그룹', GroupId=T('none'))
    m.synced('빈 그룹 이름', GroupId='')
    m.synced('다른 종류', ProtocolType='connect')
    m.synced('다른 방식', ProtocolName='sticky')
    m.synced('방식 null', ProtocolName=None)
    m.synced('종류 null', ProtocolType=None)
    m.synced('배정', (m, assignment(t, 0, 1, 2)))
    m.synced('다시 물음')
    m.synced('배정한 뒤 다른 배정', (m, assignment(t, 1)))
    describe(s, '배정 뒤', g, min(v, 6))
    m.heartbeat('정상')
    m.heartbeat('다음 세대 번호', GenerationId=m.generation + 1)
    m.heartbeat('모르는 멤버', MemberId='nobody')
    m.heartbeat('빈 번호', MemberId='')
    m.heartbeat('없는 그룹', GroupId=T('none'))
    m.heartbeat('빈 그룹 이름', GroupId='')
    m.commit('커밋', 5)
    m.commit('다음 세대 번호', 6, GenerationIdOrMemberEpoch=m.generation + 1)
    m.commit('모르는 멤버', 6, MemberId='nobody')
    m.commit('멤버 아님', 6, MemberId='', GenerationIdOrMemberEpoch=-1)
    m.commit('번호 없이 세대만', 6, MemberId='')
    m.commit('세대 없이 번호만', 6, GenerationIdOrMemberEpoch=-1)
    m.joined(m.ask('그대로 다시 참가'))
    m.synced('배정 안 함')
    m.joined(m.ask('구독 변경', Protocols=[dict(Name='range', Metadata=subscription(t, 'other'))]))
    m.joined(m.ask('배정 전 구독 변경', Protocols=[dict(Name='range', Metadata=subscription(t))]))
    m.synced('배정', (m, assignment(t, 0)))
    m.leave('모르는 멤버', MemberId='nobody', Members=[dict(MemberId='nobody')])
    m.leave('빈 그룹 이름', GroupId='')
    m.leave('없는 그룹', GroupId=T('none'))
    m.leave('빈 목록', MemberId='', Members=[])
    m.leave('정상')
    m.leave('이미 나감')
    describe(s, '모두 나감', g, min(v, 6))
    m.heartbeat('모두 나간 뒤')
    m.synced('모두 나간 뒤')
    m.commit('모두 나간 뒤 멤버로', 8)
    m.commit('모두 나간 뒤 단순 커밋', 9, MemberId='', GenerationIdOrMemberEpoch=-1)
    s.take(m.ask('나간 번호로'))
    m.id = ''
    m.joined(m.join('빈 그룹에 다시'))
    m.leave('끝')


def pair(s, v):
    g, t = T(f'pair{v}'), T('g')
    # v0 은 다시 모이는 시간을 따로 못 정함
    a, b, c = [Member(s, g, v, t, session=6000, rebalance=3000) for _ in range(3)]
    first = a.join('첫 멤버')
    second = b.join('둘째 멤버')
    s.waiting('모으는 중', first)
    describe(s, '모으는 중', g)
    a.joined(first)
    b.joined(second)
    waiting = b.sync('배정 전에 물음')
    s.waiting('리더의 배정', waiting)
    a.synced('배정', (a, assignment(t, 0, 1)), (b, assignment(t, 2)))
    s.take(waiting)
    describe(s, '둘이 나눔', g)
    third = c.join('셋째 멤버')
    s.waiting('나머지의 재참가', third)
    a.heartbeat('다시 나누는 중')
    a.synced('다시 나누는 중')
    a.commit('다시 나누는 중 커밋', 4)
    describe(s, '다시 나누는 중', g)
    first = a.ask('재참가')
    s.waiting('나머지의 재참가', first)
    b.joined(b.ask('마지막 재참가'))
    a.joined(first)
    c.joined(third)
    a.synced('한 명 빼고 배정', (a, assignment(t, 0, 1)), (b, assignment(t, 2)))
    c.synced('빠진 멤버')
    b.synced('나중에 물음')
    b.leave('나감')
    describe(s, '한 명 나감', g)
    b.heartbeat('나간 멤버')
    third = c.ask('나간 뒤 재참가')
    a.joined(a.ask('나간 뒤 재참가'))
    c.joined(third)
    # 리더가 배정을 안 보냄 - 다시 모이는 시간이 지나면 빼고 다시
    s.take(c.sync('소식 없는 리더'))
    a.heartbeat('빠진 리더')
    c.joined(c.ask('혼자 다시'))
    c.synced('혼자 다시', (c, assignment(t, 0, 1, 2)))
    describe(s, '혼자', g)
    c.leave('끝')


def lost(s, v):
    """소식이 끊긴 멤버 - 세션이 끝나거나 다시 모이는 시간이 지남"""
    g, t = T(f'lost{v}'), T('g')
    a, b = Member(s, g, v, t, rebalance=1500), Member(s, g, v, t, session=1000, rebalance=1500)
    first, second = a.join('첫 멤버'), b.join('둘째 멤버')
    a.joined(first)
    b.joined(second)
    a.synced('배정', (a, assignment(t, 0)), (b, assignment(t, 1)))
    b.synced('배정')
    started = time.time()
    beat = dict(GroupId=g, GenerationId=a.generation, MemberId=a.id)
    while call(s.port, 'Heartbeat', 0, beat)['ErrorCode'] == 0:
        assert time.time() - started < 10
        time.sleep(0.1)
    s.note('세션이 끝날 때까지 1초 안팎', 0.8 < time.time() - started < 2.5)
    a.heartbeat('다시 나누는 중')
    describe(s, '끊긴 멤버 빠짐', g)
    b.heartbeat('끊긴 멤버')
    a.joined(a.ask('재참가'))
    a.synced('배정', (a, assignment(t, 0, 1)))
    b.id = ''
    back = b.join('다시 옴')
    # 이번에는 첫 멤버가 재참가하지 않음 - v0 은 세션 시간까지 기다림
    if v > 0:
        b.joined(back)
        describe(s, '재참가 안 한 멤버 빠짐', g)
        a.heartbeat('빠진 멤버')
    if v >= 4:
        b.synced('배정', (b, assignment(t, 0, 1)))
        # 번호만 받고 안 오는 클라이언트 - 세션이 끝날 때까지 기다림
        b.session = 20000
        call(s.port, 'JoinGroup', v, dict(GroupId=g, SessionTimeoutMs=1000, RebalanceTimeoutMs=1500,
                                          ProtocolType='consumer', Protocols=[dict(Name='range', Metadata=b'')]))
        pending = b.ask('번호만 받은 클라이언트가 있을 때')
        s.waiting('오지 않는 클라이언트', pending)
        b.joined(pending)


def fixed(s, v):
    """고정 멤버 - 껐다 켜도 자리 유지"""
    g, t = T(f'fixed{v}'), T('g')
    both_ways = ('range', 'roundrobin')

    def member(name, protocols=both_ways):
        return Member(s, g, v, t, instance=name, protocols=protocols, rebalance=1500)

    a, b = member('A'), member('B')
    first, second = a.join('첫 멤버'), b.join('둘째 멤버')
    a.joined(first)
    b.joined(second)
    a.synced('배정', (a, assignment(t, 0, 1)), (b, assignment(t, 2)))
    b.synced('배정')
    describe(s, '고정 멤버 둘', g)
    again = member('B')
    again.joined(again.join('껐다 켠 멤버'))
    b.heartbeat('밀려난 멤버')
    b.heartbeat('밀려난 멤버 - 이름 없이', GroupInstanceId=None)
    b.synced('밀려난 멤버')
    if v >= 7:
        b.commit('밀려난 멤버', 3)
    s.take(b.ask('밀려난 멤버'))
    again.synced('이어받은 몫')
    again.heartbeat('이어받은 멤버')
    again.heartbeat('이름 없이', GroupInstanceId=None)
    again.heartbeat('다른 이름으로', GroupInstanceId='A')
    again.heartbeat('모르는 이름으로', GroupInstanceId='Z')
    leader = member('A')
    leader.joined(leader.join('껐다 켠 리더'))
    leader.synced('이어받은 몫')
    describe(s, '둘 다 이어받음', g)
    changed = member('B')
    changed.joined(changed.join('구독을 바꾸고 껐다 켬',
                                Protocols=[dict(Name=p, Metadata=subscription(t, 'more')) for p in both_ways]))
    describe(s, '구독이 바뀐 고정 멤버', g)
    narrow = member('B', protocols=('roundrobin',))
    pending = narrow.join('방식을 바꾸고 껐다 켬')
    s.waiting('리더의 재참가', pending)
    leader.joined(leader.ask('재참가'))
    narrow.joined(pending)
    leader.protocols = ('roundrobin', 'range')
    waiting = narrow.sync('배정 전에 물음')
    replaced = member('B', protocols=('roundrobin',))
    pending = replaced.join('배정을 기다리다 껐다 켬')
    s.take(waiting)
    twice = member('B', protocols=('roundrobin',))
    other = twice.join('참가를 기다리다 껐다 켬')
    s.take(pending)
    leader.joined(leader.ask('재참가'))
    twice.joined(other)
    leader.synced('배정', (leader, assignment(t, 0)), (twice, assignment(t, 1)))
    # 새 멤버가 와도 재참가하지 않은 고정 멤버의 자리는 유지
    c = Member(s, g, v, t, protocols=('roundrobin',), rebalance=1500)
    pending = c.join('새 멤버')
    leader.joined(leader.ask('재참가'))
    c.joined(pending)
    describe(s, '재참가 안 한 고정 멤버', g)
    leader.leave('밀려난 번호와 이름', Members=[dict(MemberId=a.id, GroupInstanceId='A')])
    leader.leave('이름만', Members=[dict(MemberId='', GroupInstanceId='B')])
    leader.leave('모르는 이름', Members=[dict(MemberId='', GroupInstanceId='Z')])
    leader.leave('이름도 번호도 없음', Members=[dict(MemberId='')])
    leader.leave('여러 명', Members=[
        dict(MemberId='nobody'), dict(MemberId=c.id), dict(MemberId='', GroupInstanceId='A')])
    describe(s, '모두 나감', g)


def crowd(s, v):
    g, t = T(f'crowd{v}'), T('g')
    people = [Member(s, g, v, t) for _ in range(MAX_SIZE + 1)]
    pending = [m.join(f'{i}번째') for i, m in enumerate(people[:-1])]
    s.take(people[-1].ask('정원 초과'))
    for m, one in zip(people, pending):
        m.joined(one)
    s.take(people[-1].ask('배정 전 정원 초과'))
    people[0].synced('배정', (people[0], b'all'))
    s.take(people[-1].ask('정원 초과'))
    people[0].leave('끝', Members=[dict(MemberId=m.id) for m in people[:-1]])


def heavy(s, v):
    """배치 하나에 담을 수 없는 배정"""
    g, t = T(f'heavy{v}'), T('g')
    m = Member(s, g, v, t)
    m.joined(m.join('참가'))
    m.synced('너무 큰 배정', (m, b'x' * 1_100_000))
    describe(s, '저장 못 함', g)
    m.leave('끝')


def commits(s, v):
    g, t = T(f'commits{v}'), T('g')

    def topic(*partitions, name=t, id=s.ids[t]):
        return dict(Name=name, TopicId=id, Partitions=partitions)

    def gone(*partitions):
        return topic(*partitions, name=T('none'), id=UNKNOWN)

    def send(label, *topics, **changes):
        commit(s, label, v, g, *topics, **changes)

    send('없는 그룹에 세대로', topic(committed(0, 1)), GenerationIdOrMemberEpoch=3)
    send('없는 그룹에 번호로', topic(committed(0, 1)), MemberId='nobody')
    send('첫 커밋', topic(committed(0, 1), committed(1, 2, '메모', 0)))
    describe(s, '멤버 없는 그룹', g)
    stored(s, '저장된 것', g)
    send('같은 파티션 두 번', topic(committed(0, 3), committed(0, 4)))
    send('메모 null', topic(committed(1, 5, None)))
    send('메모 한도', topic(committed(1, 6, 'x' * 4096), committed(2, 7, '가' * 4097), committed(0, 8)))
    send('메모가 모두 너무 김', topic(committed(1, 9, 'x' * 4097)))
    send('음수 오프셋', topic(committed(2, -5)))
    stored(s, '저장된 것', g)
    send('없는 파티션 섞임', topic(committed(9, 1), committed(0, 10), committed(-1, 1), committed(1, 11)))
    send('없는 토픽 섞임', topic(committed(0, 12)), gone(committed(0, 1), committed(1, 1)), topic(committed(1, 13)))
    send('없는 토픽만', gone(committed(0, 1)))
    send('없는 토픽만 - 없는 그룹에 세대로', gone(committed(0, 1)), GroupId=T('nogroup'), GenerationIdOrMemberEpoch=3)
    send('빈 토픽 목록')
    send('빈 파티션 목록', topic())
    send('토픽 번호 0', topic(committed(0, 1), id=ZERO))
    send('빈 이름', topic(committed(0, 1), name=''))
    send('빈 그룹 이름', topic(committed(0, 14)), GroupId='')
    stored(s, '빈 그룹 이름에 저장된 것', '')
    send('비어 있는 그룹에 세대로', topic(committed(0, 15)), GenerationIdOrMemberEpoch=0)
    send('비어 있는 그룹에 번호로', topic(committed(0, 16)), MemberId='nobody')
    send('비어 있는 그룹에 고정 이름으로', topic(committed(0, 17)), GroupInstanceId='I', GenerationIdOrMemberEpoch=0)
    send('보관 시간 정함', topic(committed(0, 18)), RetentionTimeMs=3_600_000)
    stored(s, '마지막에 저장된 것', g)


def fetches(s, v):
    g, t = T(f'fetches{v}'), T('g')
    commit(s, '준비', 10, g, dict(TopicId=s.ids[t], Partitions=[committed(0, 5, '메모', 2), committed(2, 0)]))
    commit(s, '준비 - 옛 버전', 9, g + 'old', dict(Name=t, Partitions=[committed(1, 7)]))

    def topic(*partitions, name=t, id=s.ids[t]):
        return dict(Name=name, TopicId=id, PartitionIndexes=partitions)

    def ask(label, *groups, **changes):
        groups = [dict(GroupId=name, Topics=topics) for name, topics in groups]
        response = call(s.port, 'OffsetFetch', v, {**groups[0], 'Groups': groups, **changes})
        if isinstance(response, dict) and any(one['Topics'] is None for one in groups):
            sort_offsets(response.get('Groups', [response]))
        s.note(f'OffsetFetch v{v} {label}', response)

    ask('있는 것과 없는 것', (g, [topic(0, 1, 2, 9, -1)]))
    ask('같은 파티션 두 번', (g, [topic(0, 0)]))
    ask('없는 토픽 섞임', (g, [topic(0, name=T('none'), id=UNKNOWN), topic(2)]))
    ask('없는 그룹', (T('nogroup'), [topic(0)]))
    ask('빈 그룹 이름', ('', [topic(3)]))
    ask('빈 토픽 목록', (g, []))
    ask('빈 파티션 목록', (g, [topic()]))
    ask('옛 버전으로 커밋한 것', (g + 'old', [topic(0, 1)]))
    ask('토픽 번호 0', (g, [topic(0, id=ZERO)]))
    if v >= 2:
        ask('전부', (g, None))
        ask('전부 - 없는 그룹', (T('nogroup'), None))
        ask('전부 - 옛 버전으로 커밋한 것', (g + 'old', None))
    if v >= 7:
        ask('확정된 것만', (g, [topic(0, 1)]), RequireStable=True)
    if v >= 8:
        ask('여러 그룹', (g, [topic(0)]), (T('nogroup'), [topic(0)]), (g + 'old', None), (g, None))
    if v >= 9:
        s.call('모르는 멤버', 'OffsetFetch', v, Groups=[
            dict(GroupId=g, MemberId='nobody', MemberEpoch=3, Topics=[topic(0)])])


def coordinators(s, v):
    for kind in (0, 2, 3, -1):
        for key in ('g', ''):
            s.call(f'종류 {kind} 이름 "{key}"', 'FindCoordinator', v, Key=key, KeyType=kind, CoordinatorKeys=[key])
    if v >= 4:
        s.call('여러 이름', 'FindCoordinator', v, KeyType=0, CoordinatorKeys=['a', 'b', 'a'])
        s.call('빈 목록', 'FindCoordinator', v, KeyType=0, CoordinatorKeys=[])


def internal(s, _):
    """그룹이 저장되는 토픽 - 조회는 되고 쓰기는 거절"""
    name = '__consumer_offsets'
    for v in range(0, 14):
        s.call('조회', 'Metadata', v, Topics=[dict(Name=name)], IncludeTopicAuthorizedOperations=True)
    s.call('생성', 'CreateTopics', 7, Topics=[dict(Name=name, NumPartitions=1, ReplicationFactor=1)], timeoutMs=5000)
    for v in range(3, 13):
        s.call('쓰기', 'Produce', v, Acks=1, TimeoutMs=5000, TopicData=[
            dict(Name=name, PartitionData=[dict(Index=0, Records=batch())])])
    s.call('시작 오프셋', 'ListOffsets', 9, ReplicaId=-1, Topics=[
        dict(Name=name, Partitions=[dict(PartitionIndex=0, Timestamp=-2)])])
    commit(s, '커밋', 9, T('internal'), dict(Name=name, Partitions=[committed(0, 1)]))


def removed(s, _):
    """커밋한 토픽을 지우고 같은 이름으로 다시 만듦"""
    t, busy, simple = T('removed'), T('removed-busy'), T('removed-simple')

    def make():
        made = call(s.port, 'CreateTopics', 7, dict(timeoutMs=5000, Topics=[
            dict(Name=t, NumPartitions=3, ReplicationFactor=1)]))
        s.note('토픽 생성', made['Topics'][0]['ErrorCode'])
        time.sleep(1)

    make()
    m = Member(s, busy, 9, t)
    m.joined(m.join('참가'))
    m.synced('배정', (m, assignment(t, 0, 1, 2)))
    other = dict(Name=T('g'), Partitions=[committed(0, 1)])
    commit(s, '멤버의 커밋', 9, busy, dict(Name=t, Partitions=[committed(0, 1), committed(2, 3)]), other,
           GenerationIdOrMemberEpoch=m.generation, MemberId=m.id)
    commit(s, '단순 커밋', 9, simple, dict(Name=t, Partitions=[committed(1, 5)]))
    s.call('토픽 삭제', 'DeleteTopics', 6, Topics=[dict(Name=t)], TimeoutMs=5000)
    # 응답한 뒤에 지움
    time.sleep(1)
    for when in ('지운 뒤', '다시 만든 뒤'):
        stored(s, when, busy, simple)
        describe(s, when, simple)
        m.heartbeat(when)
        commit(s, when + ' 커밋', 9, simple, dict(Name=t, Partitions=[committed(0, 7)]))
        stored(s, when + ' 커밋한 것', simple)
        if when == '지운 뒤':
            make()


def stay(s, _):
    """껐다 켠 뒤 restart_groups.py 가 이어서 보는 그룹"""
    t = T('g')

    def member(group, rebalance=60_000, **k):
        return Member(s, T(f'stay-{group}'), 9, t, session=1_800_000, rebalance=rebalance, **k)

    def save(group, *partitions, v=9, **changes):
        commit(s, '커밋', v, T(f'stay-{group}'), dict(Name=t, Partitions=partitions), **changes)

    def start(group, **k):
        m = member(group, **k)
        m.joined(m.join('참가'))
        m.synced('배정', (m, assignment(t, 0, 1)))
        return m

    wider = [dict(Name='range', Metadata=subscription(t, 'more'))]
    live = start('live')
    live.joined(live.ask('구독 변경', Protocols=wider))
    live.synced('배정', (live, assignment(t, 0, 1, 2)))
    save('live', committed(0, 7, '메모'), committed(1, 8, epoch=0), MemberId=live.id,
         GenerationIdOrMemberEpoch=live.generation)
    a, b = member('fixed', instance='A'), member('fixed', instance='B')
    first, second = a.join('첫 멤버'), b.join('둘째 멤버')
    a.joined(first)
    b.joined(second)
    a.synced('배정', (a, assignment(t, 0, 1)), (b, assignment(t, 2)))
    b.synced('배정')
    # 저장되지 않은 세대 - 켜면 그 전 세대로, 끌 때까지 배정을 기다리게 제한 시간을 길게
    start('busy', rebalance=600_000).ask('구독 변경', Protocols=wider)
    member('new', rebalance=600_000).join('배정 전')
    empty = start('empty')
    empty.commit('커밋', 5)
    empty.leave('나감')
    start('bare').leave('나감')
    save('simple', committed(0, 1), v=2, RetentionTimeMs=1)
    save('simple', committed(1, 2))
    save('expired', committed(0, 1), v=4, RetentionTimeMs=1)
    save('deleted', committed(0, 1))
    s.call('삭제', 'DeleteGroups', 2, GroupsNames=[T('stay-deleted')])
    save('partly', committed(0, 1), committed(1, 2))
    forget(s, '삭제', T('stay-partly'), (t, [0]))
    crowd = [member('crowd', client=f'cmp{i}', rebalance=40_000) for i in range(3)]
    pending = [m.join(f'{i}번째') for i, m in enumerate(crowd)]
    for m, one in zip(crowd, pending):
        m.joined(one)
    crowd[0].synced('배정', *[(m, assignment(t, i)) for i, m in enumerate(crowd)])
    for m in crowd[1:]:
        m.synced('배정')


def listed(s, word):
    """그룹 목록 - 이름에 word 가 들어간 것만"""

    def ask(label, v, **filters):
        response = call(s.port, 'ListGroups', v, filters)
        if isinstance(response, dict):
            response['Groups'] = sorted((one for one in response['Groups'] if word in one['GroupId']),
                                        key=lambda one: one['GroupId'])
        s.note(f'ListGroups v{v} {label}', response)

    for v in range(0, 6):
        ask('전부', v)
        if v >= 4:
            for states in (['Stable'], ['stable', ' EMPTY '], ['CompletingRebalance'], ['없는 단계'], ['Dead'], ['']):
                ask(f'단계 {states}', v, StatesFilter=states)
        if v >= 5:
            for types in (['classic'], ['CLASSIC'], ['consumer'], ['consumer', 'Classic'], ['없는 종류'], ['']):
                ask(f'종류 {types}', v, TypesFilter=types)
            ask('단계와 종류', v, StatesFilter=['Stable'], TypesFilter=['classic'])


def admin(s, _):
    """조회와 삭제"""
    t, word = T('g'), f'admin-{run}'
    ready, busy, simple = f'ready-{word}', f'busy-{word}', f'simple-{word}'
    m = Member(s, ready, 9, t)
    m.joined(m.join('참가'))
    m.synced('배정', (m, assignment(t, 0)))
    m.commit('커밋', 3)
    other = Member(s, busy, 9, t)
    other.joined(other.join('참가'))
    stream = Member(s, f'other-{word}', 9, t)
    stream.joined(stream.join('소비자가 아닌 멤버', ProtocolType='connect'))
    stream.synced('배정', (stream, b'x'), ProtocolType='connect')
    commit(s, '단순 커밋', 9, simple, dict(Name=t, Partitions=[committed(i, i) for i in range(3)]))
    stream.commit('소비자가 아닌 멤버의 커밋', 1)
    listed(s, word)
    for v in range(0, 7):
        for allowed in (False, True):
            s.call(f'여러 그룹 권한 {allowed}', 'DescribeGroups', v, IncludeAuthorizedOperations=allowed,
                   Groups=[ready, busy, simple, stream.group, T('none'), '', ready])
        s.call('빈 목록', 'DescribeGroups', v, Groups=[])

    forget(s, '구독 중인 토픽', ready, (t, [0, 1]))
    forget(s, '구독 중인 토픽과 없는 토픽', ready, (T('none'), [0]), (t, [0, 9]))
    forget(s, '구독 안 하는 토픽', ready, (T('g2'), [0]))
    forget(s, '소비자가 아닌 멤버가 있는 그룹', stream.group, (t, [0]))
    forget(s, '없는 그룹', T('none'), (t, [0]))
    forget(s, '없는 그룹과 없는 토픽', T('none'), (T('none'), [0]))
    forget(s, '빈 그룹 이름', '', (t, [0]))
    forget(s, '빈 목록', simple)
    forget(s, '커밋한 것과 안 한 것과 없는 파티션', simple, (t, [0, 9, 2]))
    stored(s, '삭제하고 남은 것', ready, simple, stream.group)
    for v in range(0, 3):
        name = f'gone{v}-{word}'
        commit(s, '삭제 준비', 9, name, dict(Name=t, Partitions=[committed(0, 1)]))
        response = call(s.port, 'DeleteGroups', v, dict(GroupsNames=[ready, name, T('none'), name, busy]))
        # 저장된 파티션별로 처리해 순서는 브로커마다 다름
        response['Results'].sort(key=lambda one: one['GroupId'])
        s.note(f'DeleteGroups v{v} 여러 그룹', response)
        s.call('빈 목록', 'DeleteGroups', v, GroupsNames=[])
        s.call('없는 빈 이름', 'DeleteGroups', v, GroupsNames=[''])
        describe(s, '삭제한 그룹', name)
    m.leave('나감')
    forget(s, '멤버가 나간 그룹', ready, (t, [0]))
    describe(s, '오프셋까지 지운 그룹', ready)
    stored(s, '마지막에 남은 것', ready, simple, stream.group)


SCENARIOS = [(refused_joins, range(0, 10)), (alone, range(0, 10)), (pair, range(0, 10)), (lost, range(0, 10)),
             (fixed, range(5, 10)), (crowd, range(0, 10)), (heavy, (9,)), (commits, range(2, 11)),
             (fetches, range(1, 11)), (coordinators, range(0, 7)), (internal, (0,)), (admin, (0,)), (removed, (0,)),
             (stay, (0,))]


def play(scenario, v, port, ids):
    side = Side(port)
    side.ids = {name: found[port] for name, found in ids.items()}
    try:
        scenario(side, v)
    except Exception:
        # 양쪽이 똑같이 중단돼도 다름으로 세게 포트까지
        side.log.append(('중단', f'{port} {traceback.format_exc()[-900:]}'))
    side.pool.shutdown(wait=False)
    return side.result()


def compare(jobs, topics):
    """시나리오마다 두 브로커의 기록을 짝지어 비교"""
    with ThreadPoolExecutor(32) as pool:
        played = [(scenario, v, *[pool.submit(play, scenario, v, port, topics) for port in (REAL, OURS)])
                  for scenario, v in jobs]
        for scenario, v, real, ours in played:
            for a, b in zip_longest(real.result(), ours.result(), fillvalue=('없음', None)):
                check(f'[{scenario.__name__} {v}] ' + (a[0] if a[0] == b[0] else f'{a[0]} / {b[0]}'), a[1], b[1])


def loaded(port):
    """저장된 그룹을 다 불러올 때까지 - 그동안의 요청은 거절"""
    while call(port, 'FindCoordinator', 0, dict(Key='a'))['ErrorCode'] or call(port, 'ListGroups', 5, {})['ErrorCode']:
        time.sleep(0.2)


def main():
    only = sys.argv[4:]
    # 저장할 토픽이 없던 브로커의 첫 응답 - 다시 물으면 있음
    first = [call(port, 'FindCoordinator', 4, dict(KeyType=0, CoordinatorKeys=['a', 'b'])) for port in (REAL, OURS)]
    check('FindCoordinator 첫 응답', *map(mask, first))
    for port in (REAL, OURS):
        loaded(port)
    compare([(scenario, v) for scenario, versions in SCENARIOS for v in versions
             if not only or scenario.__name__ in only or f'{scenario.__name__}{v}' in only],
            {T(name): create(T(name), 3) for name in ('g', 'g2')})


if __name__ == '__main__':
    main()
    finish()
