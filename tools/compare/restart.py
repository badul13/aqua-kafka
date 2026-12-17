"""
정상 종료 후 다시 켠 두 브로커의 응답 비교 - 실행은 run.sh
한 시간 지난 메시지는 지우는 설정으로 켜서 시간 기준 삭제도 확인

비교 제외 - 리더 교체 횟수, Kafka 는 다시 켜면 리더를 새로 뽑지만 aqua-kafka 에는 아직 없음
"""
import client
from client import *

client.compare_epoch = False


def again(name):
    return T(name), ids(T(name))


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

name, tid = again('segments')
for offset in range(0, 126, 7):
    fetch(f'재시작 후 {offset}부터', 12, name, tid, (0, offset, 1 << 22, {}), max_bytes=1 << 23)
for ts in (-1, -2, -3, *range(2, 130, 9)):
    offsets(f'재시작 후 시각 {ts}', 9, name, (0, ts, {}))
produce('재시작 후 이어 쓰기', 9, name, tid, (0, batch(pid=9100, epoch=0, seq=125)))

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
