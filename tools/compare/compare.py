"""
같은 요청을 진짜 Kafka 와 aqua-kafka 에 보내고 응답 비교 - 실행은 run.sh
사용법: compare.py <Kafka 포트> <aqua-kafka 포트>

messages/ - Kafka 4.3.0 의 공식 메시지 정의 (clients/src/main/resources/common/message)
비교 제외 - null 레코드 쓰기(Kafka 4.3.0 은 응답 없이 멈춤), v7 전의 없는 압축 번호(시작 오프셋 값만 다름),
            토픽 번호·클러스터 번호·프로듀서 번호·포트 값, ApiVersions 의 지원·기능 목록, CreateTopics 의 설정 목록
다른 응답이 있으면 종료 코드 1
"""
import gzip
import json
import pathlib
import re
import socket
import struct
import sys
import time
import uuid

MESSAGES = pathlib.Path(__file__).parent / 'messages'
REAL, OURS = int(sys.argv[1]), int(sys.argv[2])
ZERO = b'\0' * 16


def load(name):
    text = (MESSAGES / f'{name}.json').read_text(encoding='utf-8')
    return json.loads(re.sub(r'^\s*//.*$', '', text, flags=re.M))


SCHEMA = {n: load(n) for n in ['MetadataRequest', 'MetadataResponse', 'ApiVersionsRequest', 'ApiVersionsResponse',
                               'CreateTopicsRequest', 'CreateTopicsResponse', 'ProduceRequest', 'ProduceResponse',
                               'FetchRequest', 'FetchResponse', 'ListOffsetsRequest', 'ListOffsetsResponse',
                               'InitProducerIdRequest', 'InitProducerIdResponse']}


def inside(rng, v):
    if not rng or rng == 'none':
        return False
    if rng.endswith('+'):
        return v >= int(rng[:-1])
    lo, _, hi = rng.partition('-')
    return int(lo) <= v <= int(hi or lo)


def uv(n):
    out = b''
    while n > 127:
        out += bytes([n & 127 | 128])
        n >>= 7
    return out + bytes([n])


PACK = {'int8': '>b', 'int16': '>h', 'int32': '>i', 'int64': '>q'}


def enc_scalar(t, x, flex):
    if t in PACK:
        return struct.pack(PACK[t], x)
    if t == 'bool':
        return bytes([1 if x else 0])
    if t == 'uuid':
        return x
    if t == 'string':
        b = None if x is None else x.encode()
        if flex:
            return uv(0) if b is None else uv(len(b) + 1) + b
        return struct.pack('>h', -1) if b is None else struct.pack('>h', len(b)) + b
    if t == 'records':
        if flex:
            return uv(0) if x is None else uv(len(x) + 1) + x
        return struct.pack('>i', -1) if x is None else struct.pack('>i', len(x)) + x
    raise Exception(t)


DEFAULT = {'string': '', 'uuid': ZERO, 'bool': False}


def encode(fields, v, flex, d, tags=b'\0'):
    out = b''
    for f in fields:
        if not inside(f['versions'], v) or 'tag' in f:
            continue
        t = f['type']
        default = [] if t.startswith('[]') else DEFAULT.get(t, 0)
        if f.get('default') in ('true', 'false'):
            default = f['default'] == 'true'
        elif 'default' in f:
            default = None if f['default'] == 'null' else f['default'] if t == 'string' else int(str(f['default']), 0)
        x = d.get(f['name'], default)
        if t.startswith('[]'):
            if x is None:
                out += uv(0) if flex else struct.pack('>i', -1)
                continue
            out += uv(len(x) + 1) if flex else struct.pack('>i', len(x))
            for item in x:
                out += encode(f['fields'], v, flex, item) if 'fields' in f else enc_scalar(t[2:], item, flex)
        else:
            out += enc_scalar(t, x, flex)
    return out + (tags if flex else b'')


class Reader:
    def __init__(self, b):
        self.b, self.p = b, 0

    def take(self, n):
        assert self.p + n <= len(self.b), 'short'
        r = self.b[self.p:self.p + n]
        self.p += n
        return r

    def uv(self):
        n = s = 0
        while True:
            c = self.take(1)[0]
            n |= (c & 127) << s
            s += 7
            if c < 128:
                return n

    def scalar(self, t, flex):
        if t in PACK:
            return struct.unpack(PACK[t], self.take(struct.calcsize(PACK[t])))[0]
        if t == 'bool':
            return self.take(1)[0] != 0
        if t == 'uuid':
            return self.take(16)
        if t == 'records':
            n = self.uv() - 1 if flex else self.scalar('int32', flex)
            return None if n < 0 else self.take(n)
        n = self.uv() - 1 if flex else self.scalar('int16', flex)
        return None if n < 0 else self.take(n).decode()

    def value(self, f, v, flex):
        t = f['type']
        if not t.startswith('[]'):
            return self.struct(f['fields'], v, flex) if 'fields' in f else self.scalar(t, flex)
        n = self.uv() - 1 if flex else self.scalar('int32', flex)
        if n < 0:
            return None
        return [self.struct(f['fields'], v, flex) if 'fields' in f else self.scalar(t[2:], flex) for _ in range(n)]

    def struct(self, fields, v, flex):
        d = {}
        for f in fields:
            if inside(f['versions'], v) and 'tag' not in f:
                d[f['name']] = self.value(f, v, flex)
        if flex:
            for _ in range(self.uv()):
                tag, size = self.uv(), self.uv()
                end = self.p + size
                known = [f for f in fields if f.get('tag') == tag]
                d['~' + (known[0]['name'] if known else str(tag))] = self.value(known[0], v, True) if known else 'raw'
                self.p = end
        return d


def frame(key, ver, body, flex_header, corr=7, client='cmp', tags=b'\0'):
    c = struct.pack('>h', -1) if client is None else struct.pack('>h', len(client)) + client.encode()
    h = struct.pack('>hhi', key, ver, corr) + c + (tags if flex_header else b'')
    return struct.pack('>i', len(h + body)) + h + body


def talk(port, data, wait=5):
    """응답 프레임 하나 또는 'closed' / 'silent'"""
    s = socket.create_connection(('127.0.0.1', port))
    s.settimeout(wait)
    try:
        s.sendall(data)
        buf = b''
        while len(buf) < 4 or len(buf) < 4 + struct.unpack('>i', buf[:4])[0]:
            c = s.recv(65536)
            if not c:
                return 'closed'
            buf += c
        return buf
    except socket.timeout:
        return 'silent'
    except ConnectionError:
        return 'closed'
    finally:
        s.close()


KEYS = {'Produce': 0, 'Fetch': 1, 'ListOffsets': 2, 'Metadata': 3, 'ApiVersions': 18, 'CreateTopics': 19,
        'InitProducerId': 22}


def call(port, api, v, d):
    req, res = SCHEMA[api + 'Request'], SCHEMA[api + 'Response']
    flex = inside(req['flexibleVersions'], v)
    raw = talk(port, frame(KEYS[api], v, encode(req['fields'], v, flex, d), flex))
    if isinstance(raw, str):
        return raw
    r = Reader(raw[4:])
    assert r.scalar('int32', False) == 7, 'correlation'
    rflex = inside(res['flexibleVersions'], v)
    if rflex and api != 'ApiVersions':
        assert r.uv() == 0
    out = r.struct(res['fields'], v, rflex)
    assert r.p == len(r.b), f'남은 바이트 {len(r.b) - r.p}'
    return out


def mask(x, key=None):
    if isinstance(x, dict):
        return {k: mask(v, k) for k, v in x.items()}
    if isinstance(x, list):
        # 이전 실행의 토픽 제외
        if key == 'Topics' and x and 'Partitions' in x[0] and len(x) > 5:
            x = [t for t in x if run in t['Name']]
        items = [mask(i) for i in x]
        if key == 'Topics' and items and 'ErrorCode' in items[0] and 'Partitions' in items[0]:
            items.sort(key=lambda t: (t['Name'] or '', t['ErrorCode']))
        return items
    if key == 'TopicId':
        return 'zero' if x == ZERO else 'id'
    if key == 'ProducerId' and x >= 0:
        return 'n'
    if key == 'BatchIndexErrorMessage' and x:
        return re.sub(r'\[-?\d+, \d+\]', '[범위]', x)
    if isinstance(x, bytes):
        return x.hex()
    if key in ('ClusterId', 'Port') and x not in (None, 0):
        return key + ':' + (str(len(x)) if isinstance(x, str) else 'n')
    return x


same = diff = 0


def check(label, a, b):
    global same, diff
    if a == b:
        same += 1
    else:
        diff += 1
        print('다름', label)
        print('   Kafka :', str(a)[:600])
        print('   aqua  :', str(b)[:600])


def both(label, api, v, d):
    a, b = call(REAL, api, v, d), call(OURS, api, v, d)
    if api == 'CreateTopics' and isinstance(a, dict):
        for t in a['Topics'] + b['Topics']:
            if 'Configs' in t:
                t['Configs'] = '토픽 설정 - 아직 없음'
    check(f'{api} v{v} {label}', mask(a), mask(b))
    return a, b


run = format(int(time.time()) % 100000, 'x')
T = lambda n: f'{n}-{run}'

# CreateTopics - 버전마다 같은 시나리오
for v in range(2, 8):
    n = lambda s: f'{s}-{run}-v{v}'
    topic = lambda name, p=2, r=1, **k: dict(Name=name, NumPartitions=p, ReplicationFactor=r, **k)
    one = lambda label, *ts, **k: both(label, 'CreateTopics', v, dict(Topics=list(ts), timeoutMs=10000, **k))
    asg = lambda *ps: [dict(PartitionIndex=i, BrokerIds=list(b)) for i, b in ps]
    one('정상', topic(n('ok')))
    one('이미 있음', topic(n('ok')))
    one('검사만', topic(n('dry')), validateOnly=True)
    one('검사만 뒤 실제', topic(n('dry')))
    one('기본값 -1', topic(n('def'), -1, -1)) if v >= 4 else None
    one('파티션 0', topic(n('p0'), 0))
    one('파티션 -2', topic(n('p2'), -2))
    one('사본 0', topic(n('r0'), 1, 0))
    one('사본 3', topic(n('r3'), 1, 3))
    one('사본 -2', topic(n('rm'), 1, -2))
    for bad in ['', '.', '..', 'a b', '한글', 'x' * 249, 'x' * 250, 'a/b']:
        one('이름 ' + bad[:5] + str(len(bad)), topic(bad), validateOnly=True)
    one('점', topic(f'c.{run}.v{v}'))
    one('점·밑줄 겹침', topic(f'c_{run}.v{v}'))
    one('같은 요청 안 겹침', topic(f'd.{run}.v{v}'), topic(f'd_{run}.v{v}'))
    one('중복', topic(n('dup')), topic(n('dup')), topic(n('other')))
    one('내부 로그', topic('__cluster_metadata'))
    one('내부 로그 중복', topic('__cluster_metadata'), topic('__cluster_metadata'))
    one('빈 목록')
    one('만 개 초과', topic(n('big'), 10001), topic(n('small'), 1))
    one('설정 null', topic(n('cn'), Configs=[dict(Name='retention.ms', Value=None)]))
    one('모르는 설정', topic(n('cu'), Configs=[dict(Name='no.such', Value='1')]))
    one('수동 배치', topic(n('m1'), -1, -1, Assignments=asg((0, [1]), (1, [1]))))
    one('수동 + 사본', topic(n('m2'), -1, 1, Assignments=asg((0, [1]))))
    one('수동 + 개수', topic(n('m3'), 1, -1, Assignments=asg((0, [1]))))
    one('수동 중복 파티션', topic(n('m4'), -1, -1, Assignments=asg((0, [1]), (0, [1]))))
    one('수동 건너뜀', topic(n('m5'), -1, -1, Assignments=asg((0, [1]), (2, [1]))))
    one('수동 없는 브로커', topic(n('m6'), -1, -1, Assignments=asg((0, [9]))))
    one('수동 같은 브로커', topic(n('m7'), -1, -1, Assignments=asg((0, [1, 1]))))
    one('수동 빈 목록', topic(n('m8'), -1, -1, Assignments=asg((0, []))))
    one('섞임', topic(n('mix')), topic('a b'), topic(n('ok')))

time.sleep(1)
for port in (REAL, OURS):
    call(port, 'CreateTopics', 7, dict(Topics=[dict(Name=T('meta'), NumPartitions=3, ReplicationFactor=1)], timeoutMs=10000))
time.sleep(1)
ID = {p: call(p, 'Metadata', 12, dict(Topics=[dict(Name=T('meta'))]))['Topics'][0]['TopicId'] for p in (REAL, OURS)}

for v in range(0, 14):
    ask = lambda label, *names, **k: both(label, 'Metadata', v, dict(Topics=[dict(Name=x) for x in names], AllowAutoTopicCreation=False, **k))
    if v:
        both('전체(null)', 'Metadata', v, dict(Topics=None))
    ask('빈 목록')
    ask('있는 토픽', T('meta'))
    ask('중복', T('meta'), T('meta'))
    ask('이름 규칙 위반', 'a b')
    ask('빈 이름', '')
    ask('섞임', T('meta'), 'a b')
    if v >= 4:
        ask('없는 토픽', T('none'))
    if v >= 8:
        ask('권한 비트', T('meta'), 'a b', IncludeClusterAuthorizedOperations=True, IncludeTopicAuthorizedOperations=True)
    # 자동 생성 - 첫 응답은 없음, 잠시 뒤 다시 물으면 있음
    auto = dict(Topics=[dict(Name=T(f'auto{v}'))], AllowAutoTopicCreation=True)
    both('자동 생성 첫 응답', 'Metadata', v, auto)
    time.sleep(0.5)
    both('자동 생성 뒤', 'Metadata', v, auto)
    if v >= 10:
        for label, ids in [('번호 조회', None), ('없는 번호', uuid.uuid4().bytes)]:
            r = [mask(call(p, 'Metadata', v, dict(Topics=[dict(Name=None, TopicId=ids or ID[p])], IncludeTopicAuthorizedOperations=True))) for p in (REAL, OURS)]
            check(f'Metadata v{v} {label}', *r)
        both('번호·이름 모두 없음', 'Metadata', v, dict(Topics=[dict(Name=None)]))

# 레코드 배치 - magic 2
CRC_TABLE = []
for n in range(256):
    for _ in range(8):
        n = n >> 1 ^ (0x82F63B78 if n & 1 else 0)
    CRC_TABLE.append(n)


def crc32c(data):
    crc = 0xFFFFFFFF
    for b in data:
        crc = crc >> 8 ^ CRC_TABLE[(crc ^ b) & 255]
    return crc ^ 0xFFFFFFFF


def zz(n):
    return uv(n << 1 ^ n >> 63 if n >= 0 else (-n << 1) - 1)


def blob(b):
    return zz(-1) if b is None else zz(len(b)) + b


def record(i, ts=0, key=None, value=b'v', headers=()):
    body = b'\0' + zz(ts) + zz(i) + blob(key) + blob(value) + zz(len(headers))
    body += b''.join(blob(k) + blob(x) for k, x in headers)
    return zz(len(body)) + body


NOW = int(time.time() * 1000)


def batch(records=None, n=1, base=0, magic=2, attr=0, ts=NOW, max_ts=None, pid=-1, epoch=-1, seq=-1, count=None,
          last=None, crc=None, size=None, pack=lambda b: b):
    records = [record(i, i) for i in range(n)] if records is None else records
    tail = struct.pack('>hiqqqhii', attr, len(records) - 1 if last is None else last, ts,
                       ts + len(records) - 1 if max_ts is None else max_ts, pid, epoch, seq,
                       len(records) if count is None else count) + pack(b''.join(records))
    out = struct.pack('>ibI', -1, magic, crc32c(tail) if crc is None else crc) + tail
    return struct.pack('>qi', base, len(out) if size is None else size) + out


def ids(name):
    return {p: call(p, 'Metadata', 12, dict(Topics=[dict(Name=name)]))['Topics'][0]['TopicId'] for p in (REAL, OURS)}


def create(name, partitions=1):
    for port in (REAL, OURS):
        call(port, 'CreateTopics', 7, dict(Topics=[dict(Name=name, NumPartitions=partitions, ReplicationFactor=1)],
                                           timeoutMs=10000))
    time.sleep(0.5)
    return ids(name)


def each(label, api, v, make):
    """토픽 번호처럼 브로커마다 다른 값이 들어가는 요청"""
    a, b = call(REAL, api, v, make(REAL)), call(OURS, api, v, make(OURS))
    check(f'{api} v{v} {label}', *[mask(ordered(x)) for x in (a, b)])
    return a, b


def ordered(response):
    """파티션 순서 - Kafka 는 해시 순서라 비교 전에 정렬"""
    if isinstance(response, dict):
        for topics in ('Topics', 'Responses'):
            for topic in response.get(topics) or []:
                for partitions in ('Partitions', 'PartitionResponses'):
                    if partitions in topic:
                        topic[partitions].sort(key=lambda p: p.get('PartitionIndex', p.get('Index')))
    return response


def produce(label, v, name, topic_ids, *parts, acks=1, **k):
    data = [dict(Index=i, Records=r) for i, r in parts]
    return each(label, 'Produce', v, lambda p: dict(Acks=acks, TimeoutMs=5000, TopicData=[
        dict(Name=name, TopicId=topic_ids[p], PartitionData=data)], **k))


def fetch(label, v, name, topic_ids, *parts, wait=0, min_bytes=1, max_bytes=1 << 20, **k):
    data = [dict(Partition=i, FetchOffset=o, PartitionMaxBytes=m, **x) for i, o, m, x in parts]
    return each(label, 'Fetch', v, lambda p: dict(MaxWaitMs=wait, MinBytes=min_bytes, MaxBytes=max_bytes, Topics=[
        dict(Topic=name, TopicId=topic_ids[p], Partitions=data)], **k))


def offsets(label, v, name, *parts, **k):
    data = [dict(PartitionIndex=i, Timestamp=ts, **x) for i, ts, x in parts]
    return each(label, 'ListOffsets', v, lambda p: dict(ReplicaId=-1, Topics=[dict(Name=name, Partitions=data)], **k))


NOWHERE = {REAL: uuid.uuid4().bytes, OURS: uuid.uuid4().bytes}
BIG = [record(i, i, value=b'x' * 500) for i in range(4)]

for v in range(3, 14):
    name = T(f'produce{v}')
    tid = create(name, 3)
    send = lambda label, *parts, **k: produce(label, v, name, tid, *parts, **k)
    send('한 건', (0, batch()))
    send('세 건', (0, batch(n=3)))
    send('키·헤더·빈 값', (0, batch([record(0, 0, b'k', None, [(b'h', b'1'), (b'n', None)])])))
    send('acks -1', (0, batch()), acks=-1)
    send('acks 2', (0, batch()), acks=2)
    send('파티션 셋', (0, batch()), (1, batch(n=2)), (2, batch()))
    send('없는 파티션 섞임', (0, batch()), (9, batch()), (-1, batch()))
    produce('없는 토픽', v, T('none'), NOWHERE, (0, batch()))
    send('gzip', (0, batch(n=5, attr=1, pack=gzip.compress)))
    send('깨진 gzip', (0, batch(n=5, attr=1, pack=lambda b: b'zzzz' + b)))
    send('잘린 gzip', (0, batch(n=5, attr=1, pack=lambda b: gzip.compress(b)[:-12])))
    for codec, code in [('snappy', 2), ('lz4', 3), ('zstd', 4)]:
        if codec == 'zstd' and v < 7:
            send(codec + ' 옛 버전', (0, batch(attr=code)))
    send('빈 레코드', (0, b''))
    send('배치 둘', (0, batch() + batch()))
    send('뒤에 남는 몇 바이트', (0, batch() + b'zz'))
    send('magic 1', (0, batch(magic=1)))
    send('magic 3', (0, batch(magic=3)))
    send('crc 틀림', (0, batch(crc=1)))
    send('길이 너무 작음', (0, batch(size=5)))
    send('길이가 실제보다 큼', (0, batch(size=5000)))
    send('첫 오프셋 1', (0, batch(base=1)))
    send('개수 틀림', (0, batch(n=2, count=3)))
    send('개수 0', (0, batch(n=1, count=0)))
    send('마지막 순번 음수', (0, batch(last=-1, count=0)))
    send('적힌 것보다 적음', (0, batch(n=1, count=2, last=1)))
    send('적힌 것보다 많음', (0, batch(n=3, count=2, last=1)))
    send('레코드 길이 틀림', (0, batch([b'\x40' + record(0)[1:]])))
    send('레코드 안쪽 길이 틀림', (0, batch([record(0)[:-3] + b'\x40v\0'])))
    if v >= 7:
        send('압축 번호 7', (0, batch(attr=7)))
    send('gzip 적힌 것보다 적음', (0, batch(n=1, count=2, last=1, attr=1, pack=gzip.compress)))
    send('제어 배치', (0, batch(attr=32)))
    send('트랜잭션 배치', (0, batch(attr=16, pid=1, epoch=0, seq=0)))
    send('먼 미래', (0, batch(ts=NOW + 10 ** 8, n=2)))
    send('아주 옛날', (0, batch(ts=1)))
    send('시각 없음', (0, batch([record(0)], ts=-1, max_ts=-1)))
    send('가장 늦은 시각 틀림', (0, batch(n=3, max_ts=NOW + 99)))
    send('저장 시각 표시', (0, batch(attr=8)))
    send('너무 큼', (0, batch([record(0, value=b'x' * 1048600)])))
    send('성공과 실패 섞임', (0, batch()), (1, batch(crc=1)), (2, batch(base=1)))
    send('모르는 프로듀서의 중간 순번', (1, batch(pid=9000, epoch=0, seq=7)))
    send('순번 음수', (1, batch(pid=9001, epoch=0, seq=-1)))
    send('첫 배치', (1, batch(n=2, pid=9002, epoch=0, seq=0)))
    send('다음 배치', (1, batch(n=2, pid=9002, epoch=0, seq=2)))
    send('재전송', (1, batch(n=2, pid=9002, epoch=0, seq=0)))
    send('건너뛴 순번', (1, batch(pid=9002, epoch=0, seq=9)))
    send('겹치지만 다른 묶음', (1, batch(n=3, pid=9002, epoch=0, seq=0)))
    send('새 epoch 중간 순번', (1, batch(pid=9002, epoch=1, seq=5)))
    send('새 epoch', (1, batch(pid=9002, epoch=1, seq=0)))
    send('옛 epoch', (1, batch(pid=9002, epoch=0, seq=4)))
    for i in range(6):
        send(f'여섯 배치 {i}', (2, batch(pid=9003, epoch=0, seq=i)))
    send('다섯 개 전 재전송', (2, batch(pid=9003, epoch=0, seq=1)))
    send('여섯 개 전 재전송', (2, batch(pid=9003, epoch=0, seq=0)))
    send('순번 끝', (2, batch(n=2, pid=9004, epoch=0, seq=2 ** 31 - 1)))
    send('순번 처음으로', (2, batch(pid=9004, epoch=0, seq=1)))
    # 저장된 바이트까지 같은지
    for i in range(3):
        fetch(f'쓴 것 다시 읽기 {i}', 12, name, tid, (i, 0, 1 << 20, {}))

name = T('fetch')
tid = create(name, 4)
produce('읽기 준비', 9, name, tid, (0, batch(n=3)), (1, batch(BIG)))
for i in range(20):
    produce('읽기 준비', 9, name, tid, (0, batch(n=2, ts=NOW + i * 10)), (1, batch(BIG)))
for v in range(4, 19):
    read = lambda label, *parts, **k: fetch(label, v, name, tid, *parts, **k)
    read('처음부터', (0, 0, 1 << 20, {}))
    read('배치 중간부터', (0, 10, 1 << 20, {}))
    read('끝', (0, 43, 1 << 20, {}))
    read('끝 다음', (0, 44, 1 << 20, {}))
    read('음수', (0, -1, 1 << 20, {}))
    read('빈 파티션', (2, 0, 1 << 20, {}))
    read('파티션 상한에서 잘림', (0, 0, 300, {}))
    read('첫 배치보다 작은 상한', (1, 0, 10, {}))
    read('둘째 파티션은 상한 지킴', (1, 0, 10, {}), (0, 0, 10, {}))
    read('전체 상한', (1, 0, 1 << 20, {}), (0, 0, 1 << 20, {}), max_bytes=3000)
    read('전체 상한 0', (1, 0, 1 << 20, {}), max_bytes=0)
    read('없는 파티션 섞임', (0, 40, 1 << 20, {}), (9, 0, 1 << 20, {}), (1, 80, 1 << 20, {}))
    read('같은 파티션 두 번', (0, 0, 1 << 20, {}), (0, 41, 1 << 20, {}))
    read('커밋된 것만', (0, 40, 1 << 20, {}), IsolationLevel=1)
    read('커밋된 것만 - 끝', (0, 43, 1 << 20, {}), IsolationLevel=1)
    read('기다려도 없음', (0, 43, 1 << 20, {}), wait=300)
    read('모자란 채 시간 초과', (0, 41, 1 << 20, {}), wait=300, min_bytes=10000)
    fetch('없는 토픽', v, T('none'), NOWHERE, (0, 0, 1 << 20, {}))
    each('빈 목록', 'Fetch', v, lambda p: dict(MaxWaitMs=300, MinBytes=1, MaxBytes=1 << 20, Topics=[]))
    if v >= 7:
        read('새 세션', (0, 40, 1 << 20, {}), SessionEpoch=0)
        read('모르는 세션', (0, 40, 1 << 20, {}), SessionId=123, SessionEpoch=5)
        read('세션 끝내기', (0, 40, 1 << 20, {}), SessionId=123, SessionEpoch=-1)
    if v >= 9:
        read('맞는 epoch', (0, 40, 1 << 20, dict(CurrentLeaderEpoch=0)))
        read('앞선 epoch', (0, 40, 1 << 20, dict(CurrentLeaderEpoch=5)))

name = T('offsets')
tid = create(name, 4)
produce('조회 준비', 9, name, tid, (0, batch(n=3, ts=1000)), (3, batch(n=3, ts=5000, attr=1, pack=gzip.compress)))
produce('조회 준비', 9, name, tid, (0, batch([record(0, 50), record(1, 20), record(2, 50)], ts=2000, max_ts=2050)))
produce('조회 준비', 9, name, tid, (0, batch(n=2, ts=1500)))
produce('조회 준비', 9, name, tid, (2, batch([record(0)], ts=-1, max_ts=-1)))
for v in range(1, 12):
    ask = lambda label, *parts, **k: offsets(label, v, name, *parts, **k)
    for ts in (-1, -2, -3, -4, -5, -6, -7):
        for i in range(4):
            ask(f'특별한 값 {ts} 파티션 {i}', (i, ts, {}))
    for ts in (0, 1000, 1001, 1002, 1003, 1500, 2000, 2020, 2021, 2050, 2051):
        ask(f'시각 {ts}', (0, ts, {}))
    for ts in (5000, 5001, 5003):
        ask(f'gzip 시각 {ts}', (3, ts, {}))
    ask('빈 파티션 시각', (1, 0, {}))
    ask('없는 파티션', (9, -1, {}))
    ask('여러 파티션', (0, -1, {}), (1, -1, {}), (3, -2, {}))
    ask('같은 파티션 두 번', (0, -1, {}), (0, -2, {}))
    offsets('없는 토픽', v, T('none'), (0, -1, {}))
    if v >= 4:
        ask('앞선 epoch', (0, -1, dict(CurrentLeaderEpoch=5)))

# 방금 뜬 Kafka 는 첫 번호를 받을 때까지 14 (COORDINATOR_LOAD_IN_PROGRESS)
NEW_ID = dict(TransactionalId=None, TransactionTimeoutMs=60000)
while call(REAL, 'InitProducerId', 5, NEW_ID)['ErrorCode'] == 14:
    time.sleep(0.5)
for v in range(0, 7):
    both('번호 발급', 'InitProducerId', v, NEW_ID)
    if v >= 3:
        both('있던 번호로', 'InitProducerId', v, dict(TransactionalId=None, TransactionTimeoutMs=1, ProducerId=5, ProducerEpoch=0))
        both('epoch 만', 'InitProducerId', v, dict(TransactionalId=None, TransactionTimeoutMs=1, ProducerId=-1, ProducerEpoch=0))

for v in range(0, 5):
    a, b = [call(p, 'ApiVersions', v, dict(ClientSoftwareName='cmp', ClientSoftwareVersion='1.0')) for p in (REAL, OURS)]
    mine = {k['ApiKey'] for k in b['ApiKeys']}
    a['ApiKeys'] = [k for k in a['ApiKeys'] if k['ApiKey'] in mine]
    a = {k: x for k, x in a.items() if not k.startswith('~')}  # 클러스터 기능 목록 - aqua-kafka 에 없음
    check(f'ApiVersions v{v}', a, b)
for name in ['', 'bad name', '-x', 'x-', 'a.b-c']:
    both('이름 ' + name, 'ApiVersions', 4, dict(ClientSoftwareName=name, ClientSoftwareVersion='1'))  if name != 'a.b-c' else None


def raw(label, data):
    a, b = talk(REAL, data, 3), talk(OURS, data, 3)
    check('바이트 ' + label, a if isinstance(a, str) else a.hex(), b if isinstance(b, str) else b.hex())


soft = uv(4) + b'cmp' + uv(4) + b'1.0'
for v in (5, 127, 32767, -1):
    raw(f'ApiVersions v{v}', frame(18, v, soft + b'\0', True))
raw('ApiVersions v5 빈 본문', frame(18, 5, b'', False))
raw('Metadata v14', frame(3, 14, b'\0' * 8, True))
raw('Metadata v-1', frame(3, -1, b'\0' * 8, False))
raw('CreateTopics v1', frame(19, 1, b'\0' * 20, False))
# acks=0 - 응답 없이 같은 접속의 다음 요청으로, 실패하면 접속 종료
name = T('silent')
tid = create(name)
for label, index in [('acks 0', 0), ('acks 0 없는 파티션', 9)]:
    got = []
    for port in (REAL, OURS):
        body = encode(SCHEMA['ProduceRequest']['fields'], 9, True, dict(Acks=0, TimeoutMs=5000, TopicData=[
            dict(Name=name, PartitionData=[dict(Index=index, Records=batch())])]))
        got.append(talk(port, frame(0, 9, body, True) + frame(18, 0, b'', False, corr=8), 3))
    check(label, *[x if isinstance(x, str) else x[4:8].hex() for x in got])
fetch('acks 0 로 쓴 것', 12, name, tid, (0, 0, 1 << 20, {}))
raw('없는 종류 9999', frame(9999, 0, b'', False))
raw('길이 음수', struct.pack('>i', -5))
raw('길이 0', struct.pack('>i', 0))
raw('길이 초과', struct.pack('>i', 104857601) + b'abc')
raw('짧은 머리', struct.pack('>i', 6) + b'\0\x03\0\x01\0\0')
raw('본문 모자람', frame(3, 1, b'\0\0\0\5', False))
raw('배열 길이 과장', frame(3, 1, b'\x7f\xff\xff\xff', False))
raw('null 금지 자리', frame(3, 1, struct.pack('>ih', 1, -1), False))
raw('HTTP 요청', b'GET / HTTP/1.1\r\nHost: x\r\n\r\n')
# 아래 응답에는 포트·클러스터 번호가 섞여 있어 길이만
for label, data in [('client id null', frame(18, 0, b'', False, client=None)),
                    ('모르는 태그', frame(18, 3, soft + b'\1\x63\2ab', True, tags=b'\1\x05\1z')),
                    ('뒤에 남는 바이트', frame(18, 0, b'zzzz', False))]:
    a, b = talk(REAL, data, 3), talk(OURS, data, 3)
    check('바이트 ' + label, isinstance(a, bytes), isinstance(b, bytes))

# 한 접속에 요청 여러 개 - 응답 순서
for port in (REAL, OURS):
    s = socket.create_connection(('127.0.0.1', port))
    s.sendall(b''.join(frame(18, 0, b'', False, corr=i) for i in range(50)))
    s.settimeout(5)
    got, buf = [], b''
    while len(got) < 50:
        buf += s.recv(65536)
        while len(buf) >= 4 and len(buf) >= 4 + struct.unpack('>i', buf[:4])[0]:
            n = struct.unpack('>i', buf[:4])[0]
            got.append(struct.unpack('>i', buf[4:8])[0])
            buf = buf[4 + n:]
    check(f'이어 보낸 50개 순서 :{port}', got, list(range(50)))
    s.close()

print(f'같음 {same} / 다름 {diff}')
sys.exit(1 if diff else 0)
