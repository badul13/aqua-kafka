"""
정상 종료한 두 브로커의 데이터 폴더 비교 - 파일 이름과 바이트까지, 실행은 run.sh
사용법: files.py <Kafka 폴더> <aqua-kafka 폴더> <실행 번호> <그룹 비교의 실행 번호>

그룹이 저장된 __consumer_offsets 는 기록을 풀어 그룹마다 순서대로 비교 - 멤버 번호와 시각은 브로커마다 다름

비교 제외 - partition.metadata 의 토픽 번호 값, 첫 메시지 전의 폴더(aqua-kafka 는 만들지 않음),
            __consumer_offsets 의 기록을 배치로 묶은 자리, 지운 토픽의 오프셋을 지운 순서(Kafka 는 해시 순서)
"""
import pathlib
import re
import sys
from itertools import groupby, zip_longest

from codec import *

REAL, OURS = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])
run, groups_run = sys.argv[3:5]
TOPIC_ID = re.compile(rb'(?<=topic_id: )[\w-]{22}')
#: 지운 토픽의 폴더에 붙는 무작위 이름
RETIRED = re.compile(r'\.[0-9a-f]{32}(?=-(delete|stray)$)')
#: 배치 머리 - 시작 오프셋부터 레코드 수까지
HEAD = struct.Struct('>qiibIhiqqqhii')
KINDS = {SCHEMA[kind + 'Key']['apiKey']: kind for kind in ('OffsetCommit', 'GroupMetadata')}


def unused(folder):
    """메시지를 받은 적 없는 파티션"""
    return all(int(log.stem) == 0 and not log.stat().st_size for log in folder.glob('*.log'))


def files(root):
    found = {}
    for folder in root.iterdir():
        if folder.is_dir() and run in folder.name and not unused(folder):
            name = RETIRED.sub('.무작위', folder.name)
            found.update({f'{name}/{f.name}': TOPIC_ID.sub(b'number', f.read_bytes()) for f in folder.iterdir()
                          if not f.name.endswith('.deleted')})
    return found


def points(root):
    lines = (root / 'recovery-point-offset-checkpoint').read_text().splitlines()[2:]
    return {line for line in lines if run in line}


class Records(Reader):

    def zigzag(self):
        n = self.uv()
        return n >> 1 ^ -(n & 1)

    def blob(self):
        n = self.zigzag()
        return None if n < 0 else self.take(n)

    def record(self):
        self.zigzag(), self.take(1), self.zigzag(), self.zigzag()
        key, value = self.blob(), self.blob()
        assert self.zigzag() == 0, '헤더가 있는 기록'
        return key, value


def message(name, data):
    """버전 번호가 앞에 붙은 메시지"""
    schema, reader = SCHEMA[name], Reader(data)
    version = 0 if name.endswith('Key') else reader.scalar('int16', False)
    if name.endswith('Key'):
        reader.take(2)
    found = reader.struct(schema['fields'], version, inside(schema['flexibleVersions'], version))
    assert reader.p == len(data), f'{name} 에 남은 바이트'
    return dict(found, version=version)


def same_for_both(value, names):
    """브로커마다 다른 값 - 시각은 저장한 시각부터의 거리로, 멤버 번호는 리더부터 이름으로"""
    if value is None:
        return '지움'
    if 'commitTimestamp' in value:
        if value.get('expireTimestamp', -1) >= 0:
            value['expireTimestamp'] -= value['commitTimestamp']
        value['commitTimestamp'] = '시각' if value['commitTimestamp'] > 0 else value['commitTimestamp']
        if '~topicId' in value:
            value['~topicId'] = '번호' if value['~topicId'] != ZERO else '0'
        return value
    value['currentStateTimestamp'] = '시각' if value['currentStateTimestamp'] > 0 else value['currentStateTimestamp']
    value['members'].sort(key=lambda m: (m['memberId'] != value['leader'], names.get(m['memberId'], 0),
                                         m['groupInstanceId'] or '', m['clientId'], m['assignment']))
    for member in value['members']:
        member['memberId'] = names.setdefault(member['memberId'], len(names) + 1)
    value['leader'] = names.get(value['leader'], value['leader'])
    return value


def of_deleted_topic(record):
    """토픽을 지워서 같이 지운 오프셋 - 토픽 이름은 groups.py 의 removed"""
    _, kind, key, value = record
    return kind == 'OffsetCommit' and value == '지움' and key['topic'].startswith('removed-')


def in_order(records):
    """지운 토픽의 오프셋끼리만 파티션 순으로"""
    ordered = []
    for deleted, run_of in groupby(records, of_deleted_topic):
        ordered += sorted(run_of, key=lambda one: one[2]['partition']) if deleted else run_of
    return ordered


def groups(root):
    """그룹마다 저장된 기록을 순서대로, 배치 머리 값은 나온 종류만"""
    found, heads, names = {}, set(), {}
    for log in sorted(root.glob('__consumer_offsets-*/*.log')):
        data, at = log.read_bytes(), 0
        while at < len(data):
            _, size, epoch, magic, _, attributes, _, _, _, pid, pid_epoch, seq, count = HEAD.unpack_from(data, at)
            heads.add(('magic', magic, 'attributes', attributes, 'epoch', epoch, 'producer', pid, pid_epoch, seq))
            reader = Records(data[at + HEAD.size:at + 12 + size])
            for _ in range(count):
                key, value = reader.record()
                kind = KINDS[struct.unpack_from('>h', key)[0]]
                key = message(kind + 'Key', key)
                group = key['group']
                value = None if value is None else message(kind + 'Value', value)
                found.setdefault(group, []).append(
                    (log.parent.name, kind, key, same_for_both(value, names.setdefault(group, {}))))
            assert reader.p == len(reader.b), '배치 끝이 안 맞음'
            at += 12 + size
    return {group: in_order(records) for group, records in found.items() if groups_run in group}, heads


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
print(f'files.py - 같은 파일 {len(real) - len([n for n in different if n in real])} / 다른 파일 {len(different)} {kinds}')

(real, real_heads), (ours, our_heads) = groups(REAL), groups(OURS)
assert real, '저장된 그룹이 없음'
records = 0
if real_heads != our_heads:
    other.add('배치 머리')
    print('다름 그룹 기록의 배치 머리\n   Kafka :', real_heads, '\n   aqua  :', our_heads)
for group in sorted(real.keys() | ours.keys()):
    pairs = list(zip_longest(real.get(group, []), ours.get(group, [])))
    records += len(pairs)
    for i, (a, b) in enumerate(pairs):
        if a != b:
            other.add(group)
            print(f'다름 그룹 {group} 의 {i + 1}번째 기록 (모두 {len(real.get(group, []))} / {len(ours.get(group, []))}개)')
            print('   Kafka :', str(a)[:700])
            print('   aqua  :', str(b)[:700])
            break
print(f'files.py - 저장된 그룹 {len(real)}개의 기록 {records}개, 다른 그룹 {len(other & (real.keys() | ours.keys()))}개')
sys.exit(1 if different or other else 0)
