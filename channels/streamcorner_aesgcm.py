# -*- coding: utf-8 -*-
"""AES-128-GCM in Python puro, ottimizzato per i payload di StreamCorner.

Il transport del sito usa AES-128-GCM (nonce di 12 byte, tag di 16 byte
anteposto al ciphertext) con chiave fissa e AAD che lega richiesta/risposta.
Qui c'e' solo il primitivo: T-table per AES e tabelle a byte per GHASH,
cosi' decifrare liste anche da ~100 KB resta veloce su Kodi.
"""

import struct

_M32 = 0xffffffff
_R = 0xe1000000000000000000000000000000


# ---------------------------------------------------------------- AES-128

def _gf_mul8(a, b):
    r = 0
    for _ in range(8):
        if b & 1:
            r ^= a
        hi = a & 0x80
        a = (a << 1) & 0xff
        if hi:
            a ^= 0x1b
        b >>= 1
    return r


def _gf_inv8(a):
    r = 1
    e = 254
    while e:
        if e & 1:
            r = _gf_mul8(r, a)
        a = _gf_mul8(a, a)
        e >>= 1
    return r


def _make_sbox():
    box = bytearray(256)
    for x in range(256):
        y = _gf_inv8(x) if x else 0
        z = y
        for _ in range(4):
            y = ((y << 1) | (y >> 7)) & 0xff
            z ^= y
        box[x] = z ^ 0x63
    return bytes(box)


_SBOX = _make_sbox()


def _make_tables():
    te0 = [0] * 256
    for i, s in enumerate(_SBOX):
        s2 = ((s << 1) ^ 0x1b) & 0xff if s & 0x80 else (s << 1)
        s3 = s2 ^ s
        te0[i] = (s2 << 24) | (s << 16) | (s << 8) | s3

    def ror8(v):
        return ((v >> 8) | ((v & 0xff) << 24)) & _M32

    te1 = [ror8(v) for v in te0]
    te2 = [ror8(v) for v in te1]
    te3 = [ror8(v) for v in te2]
    return tuple(te0), tuple(te1), tuple(te2), tuple(te3)


_TE0, _TE1, _TE2, _TE3 = _make_tables()


def _expand_key(key):
    w = list(struct.unpack('>4I', key))
    rcon = 1
    sbox = _SBOX
    for i in range(4, 44):
        t = w[i - 1]
        if not (i & 3):
            t = ((t << 8) | (t >> 24)) & _M32
            t = ((sbox[t >> 24] << 24) |
                 (sbox[(t >> 16) & 0xff] << 16) |
                 (sbox[(t >> 8) & 0xff] << 8) |
                 sbox[t & 0xff])
            t ^= rcon << 24
            rcon = ((rcon << 1) ^ 0x1b) & 0xff if rcon & 0x80 else rcon << 1
        w.append(w[i - 4] ^ t)
    return tuple(w)


def _encrypt_words(rk, s0, s1, s2, s3, te0=_TE0, te1=_TE1,
                   te2=_TE2, te3=_TE3):
    s0 ^= rk[0]
    s1 ^= rk[1]
    s2 ^= rk[2]
    s3 ^= rk[3]
    for r in range(4, 40, 4):
        t0 = (te0[s0 >> 24] ^ te1[(s1 >> 16) & 0xff] ^
              te2[(s2 >> 8) & 0xff] ^ te3[s3 & 0xff] ^ rk[r])
        t1 = (te0[s1 >> 24] ^ te1[(s2 >> 16) & 0xff] ^
              te2[(s3 >> 8) & 0xff] ^ te3[s0 & 0xff] ^ rk[r + 1])
        t2 = (te0[s2 >> 24] ^ te1[(s3 >> 16) & 0xff] ^
              te2[(s0 >> 8) & 0xff] ^ te3[s1 & 0xff] ^ rk[r + 2])
        t3 = (te0[s3 >> 24] ^ te1[(s0 >> 16) & 0xff] ^
              te2[(s1 >> 8) & 0xff] ^ te3[s2 & 0xff] ^ rk[r + 3])
        s0, s1, s2, s3 = t0, t1, t2, t3

    sbox = _SBOX
    o0 = ((sbox[s0 >> 24] << 24) |
          (sbox[(s1 >> 16) & 0xff] << 16) |
          (sbox[(s2 >> 8) & 0xff] << 8) |
          sbox[s3 & 0xff]) ^ rk[40]
    o1 = ((sbox[s1 >> 24] << 24) |
          (sbox[(s2 >> 16) & 0xff] << 16) |
          (sbox[(s3 >> 8) & 0xff] << 8) |
          sbox[s0 & 0xff]) ^ rk[41]
    o2 = ((sbox[s2 >> 24] << 24) |
          (sbox[(s3 >> 16) & 0xff] << 16) |
          (sbox[(s0 >> 8) & 0xff] << 8) |
          sbox[s1 & 0xff]) ^ rk[42]
    o3 = ((sbox[s3 >> 24] << 24) |
          (sbox[(s0 >> 16) & 0xff] << 16) |
          (sbox[(s1 >> 8) & 0xff] << 8) |
          sbox[s2 & 0xff]) ^ rk[43]
    return o0 & _M32, o1 & _M32, o2 & _M32, o3 & _M32


def _encrypt_block(rk, block):
    s0, s1, s2, s3 = struct.unpack('>4I', block)
    return struct.pack('>4I', *_encrypt_words(rk, s0, s1, s2, s3))


# ---------------------------------------------------------------- GHASH

def _gf128_mul(x, y):
    z = 0
    v = y
    for i in range(127, -1, -1):
        if (x >> i) & 1:
            z ^= v
        if v & 1:
            v = (v >> 1) ^ _R
        else:
            v >>= 1
    return z


def _make_ghash_tables(h):
    bits = [_gf128_mul(1 << k, h) for k in range(128)]
    tables = []
    for pos in range(16):
        shift = (15 - pos) * 8
        row = [0] * 256
        for val in range(1, 256):
            lsb = val & -val
            bit = lsb.bit_length() - 1
            row[val] = row[val ^ lsb] ^ bits[shift + bit]
        tables.append(tuple(row))
    return tuple(tables)


def _ghash_blocks(y, data, tables):
    t0, t1, t2, t3, t4, t5, t6, t7, \
        t8, t9, t10, t11, t12, t13, t14, t15 = tables
    view = memoryview(data)
    size = len(data)
    end = size & ~15
    for off in range(0, end, 16):
        y ^= int.from_bytes(view[off:off + 16], 'big')
        y = (t0[y >> 120] ^ t1[(y >> 112) & 0xff] ^
             t2[(y >> 104) & 0xff] ^ t3[(y >> 96) & 0xff] ^
             t4[(y >> 88) & 0xff] ^ t5[(y >> 80) & 0xff] ^
             t6[(y >> 72) & 0xff] ^ t7[(y >> 64) & 0xff] ^
             t8[(y >> 56) & 0xff] ^ t9[(y >> 48) & 0xff] ^
             t10[(y >> 40) & 0xff] ^ t11[(y >> 32) & 0xff] ^
             t12[(y >> 24) & 0xff] ^ t13[(y >> 16) & 0xff] ^
             t14[(y >> 8) & 0xff] ^ t15[y & 0xff])
    if end < size:
        tail = bytes(view[end:])
        tail += b'\x00' * (16 - len(tail))
        y ^= int.from_bytes(tail, 'big')
        y = (t0[y >> 120] ^ t1[(y >> 112) & 0xff] ^
             t2[(y >> 104) & 0xff] ^ t3[(y >> 96) & 0xff] ^
             t4[(y >> 88) & 0xff] ^ t5[(y >> 80) & 0xff] ^
             t6[(y >> 72) & 0xff] ^ t7[(y >> 64) & 0xff] ^
             t8[(y >> 56) & 0xff] ^ t9[(y >> 48) & 0xff] ^
             t10[(y >> 40) & 0xff] ^ t11[(y >> 32) & 0xff] ^
             t12[(y >> 24) & 0xff] ^ t13[(y >> 16) & 0xff] ^
             t14[(y >> 8) & 0xff] ^ t15[y & 0xff])
    return y


def _ghash_mul(y, tables):
    t0, t1, t2, t3, t4, t5, t6, t7, \
        t8, t9, t10, t11, t12, t13, t14, t15 = tables
    return (t0[y >> 120] ^ t1[(y >> 112) & 0xff] ^
            t2[(y >> 104) & 0xff] ^ t3[(y >> 96) & 0xff] ^
            t4[(y >> 88) & 0xff] ^ t5[(y >> 80) & 0xff] ^
            t6[(y >> 72) & 0xff] ^ t7[(y >> 64) & 0xff] ^
            t8[(y >> 56) & 0xff] ^ t9[(y >> 48) & 0xff] ^
            t10[(y >> 40) & 0xff] ^ t11[(y >> 32) & 0xff] ^
            t12[(y >> 24) & 0xff] ^ t13[(y >> 16) & 0xff] ^
            t14[(y >> 8) & 0xff] ^ t15[y & 0xff])


# ---------------------------------------------------------------- GCM

def _xor_bytes(a, b):
    size = len(a)
    if not size:
        return b''
    return (int.from_bytes(a, 'little') ^
            int.from_bytes(b, 'little')).to_bytes(size, 'little')


def _ctr_xor(rk, nonce, data, start=2):
    size = len(data)
    if not size:
        return b''
    blocks = (size + 15) >> 4
    stream = bytearray(blocks << 4)
    c0, c1, c2 = struct.unpack('>3I', nonce)
    counter = start
    pack_into = struct.pack_into
    encrypt = _encrypt_words
    off = 0
    for _ in range(blocks):
        o0, o1, o2, o3 = encrypt(rk, c0, c1, c2, counter)
        pack_into('>4I', stream, off, o0, o1, o2, o3)
        off += 16
        counter = (counter + 1) & _M32
    return _xor_bytes(data, stream[:size])


def _tag(rk, nonce, aad, ciphertext, tables):
    e_j0 = _encrypt_block(rk, nonce + b'\x00\x00\x00\x01')
    y = _ghash_blocks(0, aad, tables)
    y = _ghash_blocks(y, ciphertext, tables)
    lengths = struct.pack('>QQ', len(aad) << 3, len(ciphertext) << 3)
    y ^= int.from_bytes(lengths, 'big')
    y = _ghash_mul(y, tables)
    return (y ^ int.from_bytes(e_j0, 'big')).to_bytes(16, 'big')


_CACHE = {}


def _context(key):
    ctx = _CACHE.get(key)
    if ctx is None:
        rk = _expand_key(key)
        h = int.from_bytes(_encrypt_block(rk, b'\x00' * 16), 'big')
        ctx = (rk, _make_ghash_tables(h))
        _CACHE[key] = ctx
    return ctx


def encrypt(key, nonce, aad, plaintext):
    rk, tables = _context(key)
    ciphertext = _ctr_xor(rk, nonce, plaintext)
    tag = _tag(rk, nonce, aad, ciphertext, tables)
    return tag + ciphertext


def decrypt(key, nonce, aad, sealed):
    if len(sealed) < 16:
        return None
    rk, tables = _context(key)
    tag = sealed[:16]
    ciphertext = sealed[16:]
    if _tag(rk, nonce, aad, ciphertext, tables) != tag:
        return None
    return _ctr_xor(rk, nonce, ciphertext)
