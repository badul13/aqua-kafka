"""
두 브로커에 같은 요청을 보내고 응답을 비교하는 도구 - files.py 말고 모두 사용
인자: <Kafka 포트> <aqua-kafka 포트> <실행 번호>
"""
import pathlib
import re
import socket
import struct
import sys
import time

from codec import *

REAL, OURS = int(sys.argv[1]), int(sys.argv[2])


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


def call(port, api, v, d, wait=5, client='cmp'):
    req, res = SCHEMA[api + 'Request'], SCHEMA[api + 'Response']
    flex = inside(req['flexibleVersions'], v)
    raw = talk(port, frame(KEYS[api], v, encode(req['fields'], v, flex, d), flex, client=client), wait)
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


def create_all(names, partitions=1):
    for port in (REAL, OURS):
        call(port, 'CreateTopics', 7, dict(timeoutMs=10000, Topics=[
            dict(Name=name, NumPartitions=partitions, ReplicationFactor=1) for name in names]))
    time.sleep(0.5)
    return [ids(name) for name in names]


def create(name, partitions=1):
    return create_all([name], partitions)[0]


def each(label, api, v, make):
    """토픽 번호처럼 브로커마다 다른 값이 들어가는 요청"""
    a, b = call(REAL, api, v, make(REAL)), call(OURS, api, v, make(OURS))
    check(f'{api} v{v} {label}', *[mask(ordered(x)) for x in (a, b)])
    return a, b


def ordered(response):
    """토픽과 파티션 순서 - Kafka 는 해시 순서라 비교 전에 정렬"""
    if isinstance(response, dict):
        for results in ('Results', 'Responses'):
            # 바꾼 토픽마다 한 줄인 결과
            if all('ErrorCode' in one for one in response.get(results) or []):
                (response.get(results) or []).sort(
                    key=lambda one: (one['Name'] or '', one['ErrorCode'], one.get('ErrorMessage') or ''))
        for topics in ('Topics', 'Responses'):
            for topic in response.get(topics) or []:
                for partitions in ('Partitions', 'PartitionResponses'):
                    if partitions in topic:
                        topic[partitions].sort(key=lambda p: next(p[k] for k in ('PartitionIndex', 'Index', 'Partition') if k in p))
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


def epochs(label, v, name, *parts, **k):
    data = [dict(Partition=i, LeaderEpoch=e, **x) for i, e, x in parts]
    return each(label, 'OffsetForLeaderEpoch', v,
                lambda p: dict(ReplicaId=-1, Topics=[dict(Topic=name, Partitions=data)], **k))


def without_elr(config):
    """ELR 이 켜진 Kafka 가 클러스터에 따로 저장하는 min.insync.replicas 제외 - aqua-kafka 에 없는 기능"""
    if config['Name'] == 'min.insync.replicas' and config.get('ConfigSource') == 3:
        config['ConfigSource'] = 5
        config['Synonyms'] = [one for one in config['Synonyms'] if one['Source'] != 3]
    return config


def configs(label, v, *resources, **k):
    """토픽 설정 - Kafka 는 해시 순서라 이름순으로 정렬, 대상은 (종류, 이름, 물어볼 설정)"""
    asked = dict(Resources=[dict(ResourceType=kind, ResourceName=name, ConfigurationKeys=keys)
                            for kind, name, keys in resources], **k)
    found = [call(port, 'DescribeConfigs', v, asked) for port in (REAL, OURS)]
    for result in found[0]['Results'] + found[1]['Results']:
        result['Configs'] = sorted(map(without_elr, result['Configs']), key=lambda one: one['Name'])
    check(f'DescribeConfigs v{v} {label}', *found)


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
    print(f'{pathlib.Path(sys.argv[0]).name} - 같음 {same} / 다름 {diff}')
    sys.exit(1 if diff else 0)
