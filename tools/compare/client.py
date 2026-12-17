"""
두 브로커에 같은 요청을 보내고 응답을 비교하는 도구 - compare.py 와 restart.py 가 사용
인자: <Kafka 포트> <aqua-kafka 포트> <실행 번호>

messages/ - Kafka 4.3.0 의 공식 메시지 정의 (clients/src/main/resources/common/message)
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


# 리더 교체 횟수도 비교할지 - 재시작 뒤에는 끔 (restart.py)
compare_epoch = True


def without_epoch(records):
    """배치마다 PartitionLeaderEpoch 를 0 으로"""
    out, at = bytearray(records), 0
    while at + 16 <= len(out):
        out[at + 12:at + 16] = bytes(4)
        at += 12 + struct.unpack('>i', out[at + 8:at + 12])[0]
    return bytes(out)


def mask(x, key=None):
    if not compare_epoch and key == 'LeaderEpoch' and x >= 0:
        return 'n'
    if not compare_epoch and key == 'Records' and x:
        x = without_epoch(x)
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


# 토픽 이름에 붙는 실행 번호 - 재시작 앞뒤가 같은 토픽을 쓰게 run.sh 가 정함
run = sys.argv[3]
T = lambda n: f'{n}-{run}'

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


def settle(name):
    """오래된 파일 삭제가 양쪽에서 끝날 때까지 - 첫 삭제는 켜고 30초 뒤, 시작 오프셋이 3초 동안 그대로면 끝"""
    started, before, still = time.time(), None, 0
    while still < 3:
        assert time.time() - started < 90, f'오래된 파일이 안 지워짐 {before}'
        time.sleep(1)
        now = [call(p, 'ListOffsets', 9, dict(ReplicaId=-1, Topics=[dict(Name=name, Partitions=[
            dict(PartitionIndex=0, Timestamp=-2)])]))['Topics'][0]['Partitions'][0]['Offset'] for p in (REAL, OURS)]
        still = still + 1 if now == before and 0 not in now else 0
        before = now


def finish():
    print(f'같음 {same} / 다름 {diff}')
    sys.exit(1 if diff else 0)
