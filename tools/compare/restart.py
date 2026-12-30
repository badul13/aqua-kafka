"""
정상 종료 후 다시 켠 두 브로커의 응답 비교 - 실행은 run.sh
한 시간 지난 메시지는 지우는 설정으로 켜서 시간 기준 삭제도 확인
끄면서 물러난 리더를 켜면서 다시 뽑으므로 리더 교체 횟수도 늘어 있음
"""
from client import *


def again(name, suffix=''):
    """Kafka 는 켜진 뒤에도 파티션을 하나씩 리더로 올림 - 그동안의 쓰기는 거절하므로 모두 끝난 뒤부터"""
    topic, started = T(name) + suffix, time.time()
    partitions = call(REAL, 'Metadata', 12, dict(Topics=[dict(Name=topic)]))['Topics'][0]['Partitions']
    asked = dict(ReplicaId=-1, Topics=[dict(Name=topic, Partitions=[
        dict(PartitionIndex=one['PartitionIndex'], Timestamp=-1) for one in partitions])])
    while any(one['ErrorCode'] for one in call(REAL, 'ListOffsets', 9, asked)['Topics'][0]['Partitions']):
        assert time.time() - started < 30, f'리더가 안 정해짐 {topic}'
        time.sleep(0.1)
    return topic, ids(topic)


name, tid = again('produce9')
for i in range(3):
    fetch(f'재시작 후 읽기 {i}', 12, name, tid, (i, 0, 1 << 20, {}))
# 스냅샷에는 프로듀서마다 마지막 배치만 남음
produce('재시작 전 배치 재전송', 9, name, tid, (2, batch(pid=9003, epoch=0, seq=5)))
produce('그 앞 배치 재전송', 9, name, tid, (2, batch(pid=9003, epoch=0, seq=4)))
produce('이어지는 순번', 9, name, tid, (2, batch(pid=9003, epoch=0, seq=6)))
produce('옛 epoch', 9, name, tid, (1, batch(pid=9002, epoch=0, seq=4)))
produce('순번 건너뜀', 9, name, tid, (2, batch(pid=9004, epoch=0, seq=9)))
produce('순번 한 바퀴 뒤', 9, name, tid, (2, batch(pid=9004, epoch=0, seq=2)))

name, tid = again('grow-a', '-v3')
for i in range(5):
    fetch(f'재시작 후 늘린 파티션 {i}', 12, name, tid, (i, 0, 1 << 20, {}))
produce('재시작 후 늘린 파티션에 쓰기', 9, name, tid, (2, batch()), (3, batch()))

configs('재시작 후', 4, (2, T('configs'), None), (2, '__consumer_offsets', None), IncludeSynonyms=True)

name, tid = again('gone-a', '-v6')
fetch('재시작 후 다시 만든 토픽', 12, name, tid, (0, 0, 1 << 20, {}), (1, 0, 1 << 20, {}))
for one in ('b', 'c', 'd'):
    both('재시작 후 지운 토픽 ' + one, 'Metadata', 12, dict(
        Topics=[dict(Name=T(f'gone-{one}') + '-v6')], AllowAutoTopicCreation=False))

name, tid = again('segments')
for offset in range(0, 126, 7):
    fetch(f'재시작 후 {offset}부터', 12, name, tid, (0, offset, 1 << 22, {}), max_bytes=1 << 23)
for ts in (-1, -2, -3, *range(2, 130, 9)):
    offsets(f'재시작 후 시각 {ts}', 9, name, (0, ts, {}))
produce('재시작 후 이어 쓰기', 9, name, tid, (0, batch(pid=9100, epoch=0, seq=125)))
fetch('재시작 후 쓴 것 읽기', 12, name, tid, (0, 125, 1 << 20, {}))
offsets('재시작 후 쓴 것의 리더', 9, name, (0, -1, {}))
for epoch in range(-1, 5):
    epochs(f'재시작 후 교체 {epoch}', 4, name, (0, epoch, {}))
    for offset in (0, 125, 126):
        fetch(f'재시작 후 교체 {epoch} 에서 {offset}까지 읽음', 12, name, tid,
              (0, offset, 1 << 20, dict(LastFetchedEpoch=epoch)))

name, tid = again('offsets')
settle(name)
for i in range(4):
    for ts in (-1, -2, -3, 0, 1000, 5000):
        offsets(f'시간 지나 삭제 {ts}', 9, name, (i, ts, {}))
    for offset in (0, 2, 3, 8):
        fetch(f'시간 지나 삭제 {offset}', 12, name, tid, (i, offset, 1 << 20, {}))
    produce('다 지운 뒤 쓰기', 9, name, tid, (i, batch()))
    fetch('다 지운 뒤 읽기', 12, name, tid, (i, 8, 1 << 20, {}))

finish()
