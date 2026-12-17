"""
정상 종료한 두 브로커의 데이터 폴더 비교 - 파일 이름과 바이트까지, 실행은 run.sh
사용법: files.py <Kafka 폴더> <aqua-kafka 폴더> <실행 번호>

비교 제외 - 토픽 번호(partition.metadata), 리더 교체 기록(leader-epoch-checkpoint, aqua-kafka 에 아직 없음),
            첫 메시지 전의 빈 파일(aqua-kafka 는 만들지 않음)
"""
import pathlib
import sys

REAL, OURS = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])
run = sys.argv[3]
SKIP = {'partition.metadata', 'leader-epoch-checkpoint'}


def files(root):
    found = {}
    for folder in root.iterdir():
        if folder.is_dir() and run in folder.name:
            found.update({f'{folder.name}/{f.name}': f.read_bytes() for f in folder.iterdir()
                          if f.name not in SKIP and not f.name.endswith('.deleted')})
    return {name: data for name, data in found.items() if data or not name.split('/')[1].startswith('0' * 20)}


def points(root):
    lines = (root / 'recovery-point-offset-checkpoint').read_text().splitlines()[2:]
    return {line for line in lines if run in line}


assert (OURS / '.kafka_cleanshutdown').exists(), 'aqua-kafka 가 정상 종료되지 않음'
real, ours = files(REAL), files(OURS)
different = [name for name in sorted(real.keys() | ours.keys()) if real.get(name) != ours.get(name)]
for name in different:
    sizes = [len(side[name]) if name in side else '없음' for side in (real, ours)]
    print('다름', name, '- Kafka', sizes[0], '/ aqua', sizes[1])
kinds = {}
for name in real:
    kinds[pathlib.Path(name).suffix] = kinds.get(pathlib.Path(name).suffix, 0) + 1
other = points(REAL) ^ points(OURS)
for line in sorted(other):
    print('다름 recovery-point', line)
print(f'같은 파일 {len(real) - len([n for n in different if n in real])} / 다른 파일 {len(different)} {kinds}')
sys.exit(1 if different or other else 0)
