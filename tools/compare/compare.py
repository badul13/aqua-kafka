"""
같은 요청을 진짜 Kafka 와 aqua-kafka 에 보내고 응답 비교 - 실행은 run.sh
사용법: compare.py <Kafka 포트> <aqua-kafka 포트>

messages/ - Kafka 4.3.0 의 공식 메시지 정의 (clients/src/main/resources/common/message)
비교 제외 - 토픽 번호·클러스터 번호·포트 값, ApiVersions 의 지원·기능 목록, CreateTopics 의 설정 목록
다른 응답이 있으면 종료 코드 1
"""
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
                               'CreateTopicsRequest', 'CreateTopicsResponse']}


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
        n = self.uv() - 1 if flex else self.scalar('int16', flex)
        return None if n < 0 else self.take(n).decode()

    def value(self, f, v, flex):
        t = f['type']
        if not t.startswith('[]'):
            return self.scalar(t, flex)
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


KEYS = {'Metadata': 3, 'ApiVersions': 18, 'CreateTopics': 19}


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
        if key == 'Topics' and items and 'Partitions' in items[0]:
            items.sort(key=lambda t: (t['Name'] or '', t['ErrorCode']))
        return items
    if key == 'TopicId':
        return 'zero' if x == ZERO else 'id'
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
