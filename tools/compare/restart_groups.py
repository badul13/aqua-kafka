"""
정상 종료 후 다시 켠 두 브로커의 그룹 비교 - groups.py 의 stay 가 남긴 그룹, 실행은 run.sh
최대 멤버 수를 2로 줄이고 오프셋 만료를 3초마다 확인하는 설정으로 켬
"""
import time

import groups
from client import *
from groups import Member, assignment, describe, stored

NAMES = ['live', 'fixed', 'busy', 'new', 'empty', 'bare', 'simple', 'expired', 'deleted', 'partly', 'crowd']


def stayed(name):
    """stay 가 남긴 그룹"""
    return T(f'stay-{name}')


def resumed(s, _):
    t = T('g')

    def known(name):
        """저장된 멤버로 이어서 - 클라이언트 이름과 고정 이름 순서"""
        group = call(s.port, 'DescribeGroups', 6, dict(Groups=[stayed(name)]))['Groups'][0]
        back = []
        for one in sorted(group['Members'], key=lambda m: (m['ClientId'], m['GroupInstanceId'] or '')):
            m = Member(s, stayed(name), 9, t, instance=one['GroupInstanceId'], client=one['ClientId'], rebalance=60_000)
            m.id = one['MemberId']
            back.append(m)
        return back

    # 만료 검사가 한 번 돌아간 뒤부터 비교
    started = time.time()
    while call(s.port, 'DescribeGroups', 5, dict(Groups=[stayed('expired')]))['Groups'][0]['GroupState'] != 'Dead':
        assert time.time() - started < 30, '만료된 그룹이 안 지워짐'
        time.sleep(0.2)
    for name in NAMES:
        describe(s, name, stayed(name))
        stored(s, f'저장된 위치 {name}', stayed(name))
    listed = call(s.port, 'ListGroups', 5, {})
    s.note('그룹 목록', sorted((one for one in listed['Groups'] if one['GroupId'] in map(stayed, NAMES)),
                             key=lambda one: one['GroupId']))

    live, = known('live')
    live.generation = 2
    live.heartbeat('다시 켠 뒤')
    live.heartbeat('다음 세대', GenerationId=3)
    live.synced('다시 물음')
    live.commit('이어서 커밋', 9)
    late = Member(s, live.group, 9, t)
    pending = late.join('새 멤버')
    live.heartbeat('다시 나누는 중')
    live.joined(live.ask('재참가'))
    late.joined(pending)
    live.synced('배정', (live, assignment(t, 0, 1)), (late, assignment(t, 2)))
    late.synced('배정')
    describe(s, '새 멤버까지', live.group)

    a, b = known('fixed')
    again = Member(s, a.group, 9, t, instance='B')
    again.joined(again.join('껐다 켠 고정 멤버'))
    again.synced('이어받은 몫')
    a.generation = again.generation
    a.heartbeat('그대로 있던 고정 멤버')
    b.generation = again.generation
    b.heartbeat('밀려난 고정 멤버')

    busy, = known('busy')
    busy.generation = 1
    busy.heartbeat('저장된 세대')
    busy.heartbeat('저장 안 된 세대', GenerationId=2)
    busy.synced('저장된 배정')

    back = Member(s, stayed('empty'), 9, t)
    back.joined(back.join('빈 그룹에 참가'))
    # 번호를 먼저 받지 않는 버전 - 요청을 두 번 보내면 그 사이에 만료 검사가 끼어 그룹이 또 지워질 수 있음
    back = Member(s, stayed('expired'), 3, t)
    back.joined(back.join('지워진 그룹에 참가'))

    # 줄어든 최대 멤버 수 - 먼저 온 둘만, 켜면서 시작한 40초가 다 지나야 다음 세대
    s.patience = 60
    crowd = known('crowd')
    s.note('멤버 수', len(crowd))
    pending = [m.ask(f'{i}번째 재참가') for i, m in enumerate(crowd)]
    s.take(pending[2])
    crowd[2].leave('못 들어온 멤버')
    s.waiting('정원까지 참', pending[0])
    for m, one in zip(crowd[:2], pending):
        m.joined(one)
    crowd[0].synced('배정', *[(m, assignment(t, i)) for i, m in enumerate(crowd[:2])])
    crowd[1].synced('배정')
    describe(s, '줄어든 그룹', stayed('crowd'))


for port in (REAL, OURS):
    groups.loaded(port)
groups.compare([(resumed, 0)], {})
finish()
