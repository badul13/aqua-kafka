"""
Kafka 메시지를 바이트로, 바이트를 메시지로 - messages/ 의 공식 정의 그대로 해석

messages/ - Kafka 4.3.0 의 정의 (clients 와 group-coordinator 의 src/main/resources/common/message)
"""
import json
import pathlib
import re
import struct

MESSAGES = pathlib.Path(__file__).parent / 'messages'
ZERO = b'\0' * 16


def load(name):
    text = (MESSAGES / f'{name}.json').read_text(encoding='utf-8')
    schema = json.loads(re.sub(r'^\s*//.*$', '', text, flags=re.M))
    shared = {one['name']: one['fields'] for one in schema.get('commonStructs', [])}
    for f in schema['fields']:
        if f['type'].removeprefix('[]') in shared:
            f['fields'] = shared[f['type'].removeprefix('[]')]
    return schema


SCHEMA = {f.stem: load(f.stem) for f in MESSAGES.glob('*.json')}
KEYS = {name.removesuffix('Request'): SCHEMA[name]['apiKey'] for name in SCHEMA if name.endswith('Request')}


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
    if t in ('records', 'bytes'):
        if flex:
            return uv(0) if x is None else uv(len(x) + 1) + x
        return struct.pack('>i', -1) if x is None else struct.pack('>i', len(x)) + x
    raise Exception(t)


DEFAULT = {'string': '', 'uuid': ZERO, 'bool': False, 'bytes': b''}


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
        if t in ('records', 'bytes'):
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
