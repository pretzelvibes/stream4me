# -*- coding: utf-8 -*-
# ------------------------------------------------------------
# Canale per StreamCorner (strmcrnr.st)
# ------------------------------------------------------------
#
# Il sito non espone API REST "normali": ogni provider (canali, NFL, NBA,
# Paramount, ...) viene letto da host Cloudflare arbitrari
# (data.<qualcosa>.workers.dev) con una POST /corner?p=<provider>.
#
# Il corpo della richiesta e la risposta sono cifrati due volte:
#
#   richiesta esterna: magic(4) + tag(16) + nonce(24) + ct   (modulo WASM)
#   richiesta interna: magic(4) + iv(8) + tag(12) + ct       (Salsa20/12)
#   risposta esterna:  magic(4) + tag(16) + nonce(24) + ct   (modulo WASM)
#   risposta interna:  magic(4) + tag(12) + nonce(8) + ct    (Salsa20/12)
#
# La chiave dello strato interno della risposta e' derivata dal contesto
# della richiesta (token, iv interno, provider, bucket) piu' una costante
# del sito; vedi _decode().
#
# Qui sotto replichiamo esattamente il transport del browser usando un
# interprete WebAssembly MVP in Python puro (channels/streamcorner_vm.py) e il
# blob corner.wasm incorporato nell'addon (channels/streamcorner_wasm.py).
# ------------------------------------------------------------

import binascii
import base64
import datetime
import hashlib
import http.server as http_server
import json
import os
import random
import re
import socket
import socketserver
import struct
import sys
import threading
import time
import unicodedata
from collections import OrderedDict, deque
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import parse_qs, quote, unquote, urljoin, urlparse

from core import httptools, liveevents, pngsegment, support
try:
    from core import bandwidth
except Exception:
    # Test offline con uno stub del pacchetto core: carica il modulo reale.
    import importlib.util

    _bw_path = os.path.join(
        os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
        'core', 'bandwidth.py')
    _bw_spec = importlib.util.spec_from_file_location(
        'core.bandwidth', _bw_path)
    bandwidth = importlib.util.module_from_spec(_bw_spec)
    sys.modules['core.bandwidth'] = bandwidth
    _bw_spec.loader.exec_module(bandwidth)
    try:
        sys.modules.get('core').bandwidth = bandwidth
    except Exception:
        pass
from platformcode import logger

try:
    from channels import streamcorner_vm as _vm
    from channels import streamcorner_wasm as _wasm
except Exception:
    import streamcorner_vm as _vm
    import streamcorner_wasm as _wasm

host = support.config.get_channel_url().rstrip('/')

# La requests del bundle vive in lib/ (Kodi la aggiunge gia' al path, qui lo
# facciamo comunque per i test e per gli avvii "non standard").
_LIB_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'lib')
if os.path.isdir(_LIB_DIR) and _LIB_DIR not in sys.path:
    sys.path.append(_LIB_DIR)

try:
    import requests
except Exception:
    requests = None

if requests is not None:
    try:
        from requests.packages.urllib3.exceptions import InsecureRequestWarning
        requests.packages.urllib3.disable_warnings(InsecureRequestWarning)
    except Exception:
        pass

UA = ('Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
      '(KHTML, like Gecko) Chrome/157.0.0.0 Safari/537.36 Edg/157.0.0.0')

# ------------------------------------------------------------
# Costanti del transport (cambiano solo quando il sito ruota le chiavi)
# ------------------------------------------------------------

_API_KEY = (b'ninjacorner.api.31405378b2e4|7f0d63b18f2b011442e601dbd665a5e2'
            b'9356b403e89e508907238854fb8722fa')
_TRANSPORT = b'ninjacorner.transport.89b425de2d'
_OUTER = b'ninjacorner:req:outer:v4'
_GUARD = b'ninjacorner:req:guard:v4'
_RESP_OUTER = b'ninjacorner:outer:v3'
_RESP_GUARD = b'ninjacorner:guard:v2'
_TOKEN = (b'ninjacorner.token.2026|28d84e4103bc3a15bb1db2db98cfbd696'
          b'77947bb186311cbfd4878b9c30af7884cdb4d6479fe977aa51d130bd1f3d3d0')

_INNER_KEY = hashlib.sha256(_API_KEY + _TRANSPORT + _OUTER).digest()
_OUTER_KEY = b'\x00' * 32
_BUCKET_SECONDS = 300
_MAGIC = binascii.unhexlify('9cb29c1d')
_RESP_MAGIC = binascii.unhexlify('67e6e98c')

_P_IN = 0x800000
# L'uscita deve stare ben oltre l'ingresso: con 8 KB di distanza le risposte
# grandi (liste NFL, dettagli evento) sovrascrivevano il buffer d'ingresso e
# la decifratura WASM falliva.
_P_OUT = 0x900000

# Host noti: usati solo se il sito non ne pubblica di nuovi.
_FALLBACK_HOSTS = [
    'data.gigav.workers.dev',
    'data.yedmzoa.workers.dev',
    'data.ngagzipx.workers.dev',
    'data.miopks.workers.dev',
    'data.jccldjshj8sw.workers.dev',
    'data.l0o1afmju0.workers.dev',
    'data.nibflolsi9.workers.dev',
    'data.5j181.workers.dev',
    'data.rim1043.workers.dev',
    'data.kuig2.workers.dev',
    'data.senbon001.workers.dev',
    'data.senbon001-2.workers.dev',
    'data.senbon002.workers.dev',
    'data.senbon003.workers.dev',
    'data.kageyoshi001.workers.dev',
    'data.silentbyte125.workers.dev',
    'data.stealthwolf798-69b.workers.dev',
    'data.redjoy256.workers.dev',
    'data.anonfox144.workers.dev',
    'data.cripw4lk000.workers.dev',
    'data.phamviet444.workers.dev',
    'data.kanghaerin444.workers.dev',
    'data.minjikim444.workers.dev',
    'data.leehyein444.workers.dev',
    'data.daniellemarsh444.workers.dev',
]

_HOSTS_TTL = 6 * 3600
_LIST_TTL = 10 * 60
# Le liste della Home cambiano molto meno spesso di quanto serva per lo stato
# live: quest'ultimo viene ricalcolato dagli orari a ogni apertura del menu.
# Una cache piu' lunga evita di ripagare la decifratura WASM ogni 10 minuti,
# soprattutto sui dispositivi lenti.
_HOME_LIST_TTL = 30 * 60
_FAIL_TTL = 120
_HOSTS_CACHE = {'ts': 0.0, 'hosts': []}
_LIST_CACHE = {'ts': 0.0, 'data': None}
_FAIL_CACHE = {'ts': 0.0}
_EXTRA_CACHE = {'ts': 0.0, 'data': None}
_EVENTS_CACHE = {'ts': 0.0, 'data': None}
_HOME_CACHE = {'ts': 0.0, 'data': None}
_EVENT_CACHE = {}
_EVENT_TTL = 3 * 60

# Cache su disco: ogni invocazione di Kodi e' un processo separato, quindi le
# cache in memoria non sopravvivono alla navigazione tra i menu. Salvando le
# liste gia' decifrate, tornare su "Eventi Live" entro il TTL e' immediato.
_CACHE_DIR = {'path': None}


def _cache_dir():
    if _CACHE_DIR['path'] is None:
        path = ''
        try:
            path = support.config.get_data_path()
        except Exception:
            path = ''
        if not path:
            path = (os.environ.get('TEMP') or os.environ.get('TMPDIR') or
                    os.path.expanduser('~'))
        path = os.path.join(path, 'cache_streamcorner')
        try:
            if not os.path.isdir(path):
                os.makedirs(path)
        except Exception:
            pass
        _CACHE_DIR['path'] = path
    return _CACHE_DIR['path']


def _cache_file(name):
    name = re.sub(r'[^A-Za-z0-9_.-]+', '_', str(name))[:120]
    return os.path.join(_cache_dir(), name + '.json')


def _cache_read(name, ttl):
    try:
        path = _cache_file(name)
        if not os.path.isfile(path):
            return None
        if ttl and time.time() - os.path.getmtime(path) > ttl:
            return None
        with open(path, 'r', encoding='utf-8') as handle:
            return json.load(handle)
    except Exception:
        return None


def _cache_write(name, data):
    try:
        directory = _cache_dir()
        if not os.path.isdir(directory):
            os.makedirs(directory)
        path = _cache_file(name)
        tmp = path + '.tmp'
        with open(tmp, 'w', encoding='utf-8') as handle:
            json.dump(data, handle, ensure_ascii=False, separators=(',', ':'))
        os.replace(tmp, path)
    except Exception:
        pass


# Provider mostrati nella Home del sito (sezione LIVE).
_HOME_PROVIDERS = ('admin', 'nfl', 'nba', 'alpha', 'beta', 'charlie', '001')


# ============================================================
# WebAssembly / crittografia
# ============================================================

_FRAME = {'inst': None}
_FRAME_LOCK = threading.Lock()


def _instance():
    if _FRAME['inst'] is None:
        raw = base64.b64decode(_wasm.WASM_B64)
        module = _vm.Module(raw)
        inst = _vm.Instance(module, {('env', 'emscripten_notify_memory_growth'): lambda n: None})
        try:
            inst.call_export('_initialize')
        except Exception as exc:
            logger.error('streamcorner: _initialize wasm: %s' % exc)
        _FRAME['inst'] = inst
    return _FRAME['inst']


def _crypt(nonce, key, payload, flag1=0, flag2=0):
    """Wrapper WASM del sito.

    (flag1, flag2) = (0, 0) cifra (richiesta), (1, 1) decifra (risposta).
    Con flag2=0 l'uscita e' piu' lunga di 32 byte, con flag2=1 piu' corta
    di 16.
    """
    with _FRAME_LOCK:
        inst = _instance()
        buf = nonce + key + payload
        size = len(payload) + (32 if flag2 == 0 else -16)
        mem = inst.memory
        mem[_P_IN:_P_IN + len(buf)] = buf
        mem[_P_OUT:_P_OUT + 65536] = b'\x00' * 65536
        ret = inst.invoke(2, [_P_IN, len(buf), _P_OUT, max(1, size), flag1, flag2])
        if ret >= 1 << 31:
            ret -= 1 << 32
        if ret < 0 or ret > (1 << 20):
            logger.error('streamcorner: wasm crypt ha restituito %s' % ret)
            return b''
        return bytes(mem[_P_OUT:_P_OUT + ret])


def _rotl(value, bits):
    value &= 0xffffffff
    return ((value << bits) | (value >> (32 - bits))) & 0xffffffff


_SALSA_CONST = (0x61707865, 0x3320646e, 0x79622d32, 0x6b206574)


def _salsa20_12_block(key, nonce, counter, _rotl=_rotl, _unpack=struct.unpack,
                      _pack=struct.pack):
    const = _SALSA_CONST
    k = _unpack('<8I', key)
    n = _unpack('<2I', nonce)
    x = [0] * 16
    x[0] = const[0]
    x[1] = k[0]
    x[2] = k[1]
    x[3] = k[2]
    x[4] = k[3]
    x[5] = const[1]
    x[6] = n[0]
    x[7] = n[1]
    x[8] = counter & 0xffffffff
    x[9] = (counter >> 32) & 0xffffffff
    x[10] = const[2]
    x[11] = k[4]
    x[12] = k[5]
    x[13] = k[6]
    x[14] = k[7]
    x[15] = const[3]

    base = list(x)
    for _ in range(6):
        x[4] ^= _rotl(x[0] + x[12], 7)
        x[8] ^= _rotl(x[4] + x[0], 9)
        x[12] ^= _rotl(x[8] + x[4], 13)
        x[0] ^= _rotl(x[12] + x[8], 18)
        x[9] ^= _rotl(x[5] + x[1], 7)
        x[13] ^= _rotl(x[9] + x[5], 9)
        x[1] ^= _rotl(x[13] + x[9], 13)
        x[5] ^= _rotl(x[1] + x[13], 18)
        x[14] ^= _rotl(x[10] + x[6], 7)
        x[2] ^= _rotl(x[14] + x[10], 9)
        x[6] ^= _rotl(x[2] + x[14], 13)
        x[10] ^= _rotl(x[6] + x[2], 18)
        x[3] ^= _rotl(x[15] + x[11], 7)
        x[7] ^= _rotl(x[3] + x[15], 9)
        x[11] ^= _rotl(x[7] + x[3], 13)
        x[15] ^= _rotl(x[11] + x[7], 18)
        x[1] ^= _rotl(x[0] + x[3], 7)
        x[2] ^= _rotl(x[1] + x[0], 9)
        x[3] ^= _rotl(x[2] + x[1], 13)
        x[0] ^= _rotl(x[3] + x[2], 18)
        x[6] ^= _rotl(x[5] + x[4], 7)
        x[7] ^= _rotl(x[6] + x[5], 9)
        x[4] ^= _rotl(x[7] + x[6], 13)
        x[5] ^= _rotl(x[4] + x[7], 18)
        x[11] ^= _rotl(x[10] + x[9], 7)
        x[8] ^= _rotl(x[11] + x[10], 9)
        x[9] ^= _rotl(x[8] + x[11], 13)
        x[10] ^= _rotl(x[9] + x[8], 18)
        x[12] ^= _rotl(x[15] + x[14], 7)
        x[13] ^= _rotl(x[12] + x[15], 9)
        x[14] ^= _rotl(x[13] + x[12], 13)
        x[15] ^= _rotl(x[14] + x[13], 18)

    return _pack('<16I', *[(x[i] + base[i]) & 0xffffffff for i in range(16)])


def _salsa20_12_stream(key, nonce, length):
    out = []
    total = 0
    counter = 0
    while total < length:
        block = _salsa20_12_block(key, nonce, counter)
        out.append(block)
        total += len(block)
        counter += 1
    return b''.join(out)[:length]


def _xor(left, right):
    if len(left) != len(right):
        return bytes(a ^ b for a, b in zip(left, right))
    return (int.from_bytes(left, 'little') ^
            int.from_bytes(right, 'little')).to_bytes(len(left), 'little')


# ============================================================
# Transport
# ============================================================

def _build_body(provider, item_id=None):
    bucket = int(time.time() * 1000) // (_BUCKET_SECONDS * 1000)
    token = _TOKEN.decode('utf-8')
    plain = json.dumps([token, provider, bucket], separators=(',', ':')).encode('utf-8')

    iv = os.urandom(8)
    cipher = _xor(plain, _salsa20_12_stream(_INNER_KEY, iv, len(plain)))
    tag = hashlib.sha256(_INNER_KEY + iv + cipher + _GUARD).digest()[:12]
    inner = _MAGIC + iv + tag + cipher

    nonce = os.urandom(24)
    outer = _crypt(nonce, _OUTER_KEY, inner, 0, 0)
    body = _MAGIC + outer[:16] + nonce + outer[16:]

    # Contesto necessario per derivare la chiave dello strato interno
    # della risposta (lo stesso che ricostruisce il browser).
    if isinstance(provider, str):
        provider_b = provider.encode('utf-8')
    else:
        provider_b = provider
    ctx = {
        'body': body,
        'token': _TOKEN,
        'provider': provider_b,
        'bucket': bucket,
        'iv': iv,
    }
    return body, ctx


def _inner_decrypt(inner):
    if len(inner) < 25:
        return None
    iv = inner[4:12]
    tag = inner[12:24]
    cipher = inner[24:]
    plain = _xor(cipher, _salsa20_12_stream(_INNER_KEY, iv, len(cipher)))
    check = hashlib.sha256(_INNER_KEY + iv + cipher + _GUARD).digest()[:12]
    if check != tag:
        logger.error('streamcorner: tag interno non valido')
        return None
    return plain


def _response_key(ctx):
    return hashlib.sha256(_API_KEY + _TRANSPORT + ctx['token'] + ctx['iv'] +
                          ctx['provider'] + struct.pack('>I', ctx['bucket']) +
                          _RESP_OUTER).digest()


def _decode(raw, ctx=None):
    if not raw:
        return None

    if raw[:4] != _RESP_MAGIC:
        # Alcune risposte (o future versioni) possono essere JSON in chiaro.
        try:
            return json.loads(raw.decode('utf-8'))
        except Exception:
            return None

    if ctx is None or len(raw) < 44:
        return None

    try:
        mid = _crypt(raw[20:44], hashlib.sha256(ctx['body']).digest(),
                     raw[4:20] + raw[44:], 1, 1)
    except Exception as exc:
        logger.error('streamcorner: decrypt esterno: %s' % exc)
        return None

    if len(mid) < 25 or mid[:4] != _RESP_MAGIC:
        logger.error('streamcorner: envelope risposta non valido')
        return None

    tag, nonce, cipher = mid[4:16], mid[16:24], mid[24:]
    key = _response_key(ctx)
    payload = _xor(cipher, _salsa20_12_stream(key, nonce, len(cipher)))
    check = hashlib.sha256(key + nonce + cipher + _RESP_GUARD).digest()[:12]
    if check != tag:
        logger.error('streamcorner: tag risposta non valido')
        return None

    try:
        return json.loads(payload.decode('utf-8'))
    except Exception as exc:
        logger.error('streamcorner: JSON non valido: %s' % exc)
        return None


def _post_raw(url, body, headers, timeout=8):
    """POST binaria: httptools.downloadpage tratta il body come form, qui no."""
    try:
        from lib import requests
        response = requests.post(url, data=body, headers=headers, timeout=timeout, verify=False)
        return response.status_code, response.content or b''
    except Exception as exc:
        logger.error('streamcorner: requests: %s' % exc)

    from urllib.error import HTTPError
    from urllib.request import Request, urlopen

    request = Request(url, data=body, headers=headers)
    try:
        response = urlopen(request, timeout=timeout)
        return response.getcode(), response.read()
    except HTTPError as exc:
        return exc.code, exc.read()
    except Exception as exc:
        logger.error('streamcorner: urllib: %s' % exc)
        return 0, b''


def _discover_hosts():
    """Gli host data.* ruotano: li leggiamo dagli asset del sito."""
    found = []
    try:
        page = httptools.downloadpage(host + '/channels',
                                      headers={'User-Agent': UA}, timeout=15)
        html = page.data or ''
    except Exception as exc:
        logger.error('streamcorner: pagina canali: %s' % exc)
        return found

    scripts = []
    for name in re.findall(r'/assets/([A-Za-z0-9_-]+\.js)', html):
        if name not in scripts:
            scripts.append(name)

    for name in scripts[:4]:
        try:
            asset = httptools.downloadpage(host + '/assets/' + name,
                                           headers={'User-Agent': UA,
                                                    'Referer': host + '/channels'},
                                           timeout=20)
            text = asset.data or ''
        except Exception:
            continue
        for item in re.findall(r'([A-Za-z0-9][A-Za-z0-9.-]*\.workers\.dev)', text):
            if item.startswith('data.') and item not in found:
                found.append(item)
        if len(found) >= 5:
            break

    return found


def _hosts(force=False):
    now = time.time()
    if not force and _HOSTS_CACHE['hosts'] and now - _HOSTS_CACHE['ts'] < _HOSTS_TTL:
        return list(_HOSTS_CACHE['hosts'])

    if not force:
        # Gli host pubblicati restano validi a lungo: se li abbiamo gia' visti
        # (anche in una invocazione precedente) non serve rileggere il sito.
        cached = _cache_read('hosts', _HOSTS_TTL)
        if isinstance(cached, list) and cached:
            hosts = list(cached)
            random.shuffle(hosts)
            _HOSTS_CACHE['hosts'] = hosts
            _HOSTS_CACHE['ts'] = now
            return list(hosts)

        # Primo avvio: usa subito la lista nota. La discovery (lenta: pagina +
        # asset JS) viene fatta solo se questi host non rispondono.
        hosts = list(_FALLBACK_HOSTS)
        random.shuffle(hosts)
        _HOSTS_CACHE['hosts'] = hosts
        _HOSTS_CACHE['ts'] = now
        return list(hosts)

    discovered = _discover_hosts()
    hosts = discovered or list(_FALLBACK_HOSTS)
    random.shuffle(hosts)
    _HOSTS_CACHE['hosts'] = hosts
    _HOSTS_CACHE['ts'] = now
    if discovered:
        _cache_write('hosts', hosts)
    logger.info('streamcorner: %d host data disponibili' % len(hosts))
    return list(hosts)


def _provider(provider, item_id=None, refresh_hosts=False):
    """Legge un provider (/corner?p=...) provando piu' host data."""
    is_list = item_id in (None, '')
    cache_name = 'list_' + str(provider) if is_list else None
    if cache_name and not refresh_hosts:
        # Lista gia' decifrata da una invocazione precedente: nessuna rete,
        # nessuna decifratura WASM. Le liste Home durano piu' a lungo perche'
        # lo stato live viene comunque ricalcolato dagli orari.
        ttl = _HOME_LIST_TTL if provider in _HOME_PROVIDERS else _LIST_TTL
        cached = _cache_read(cache_name, ttl)
        if cached is not None:
            return cached

    body, ctx = _build_body(provider, item_id)
    path = '/corner?p=' + provider
    if item_id not in (None, ''):
        path += '&id=' + quote(str(item_id))

    headers = {
        'User-Agent': UA,
        'Accept': 'application/octet-stream',
        'Content-Type': 'text/plain',
        'Origin': host,
        'Referer': host + '/',
    }

    now = time.time()
    if not refresh_hosts and now - _FAIL_CACHE['ts'] < _FAIL_TTL:
        # Il servizio era gia' irraggiungibile poco fa: non tempestare gli host.
        logger.info('streamcorner: servizio in errore, salto il tentativo')
        if cache_name:
            stale = _cache_read(cache_name, 0)
            if stale is not None:
                logger.info('streamcorner: provider %s: uso cache scaduta' % provider)
                return stale
        return None

    def _try(data_hosts):
        for data_host in data_hosts:
            url = 'https://' + data_host + path
            code, raw = _post_raw(url, body, headers)
            if code == 200 and raw:
                parsed = _decode(raw, ctx)
                if parsed is not None:
                    return parsed
            logger.error('streamcorner: %s -> %s %s' % (data_host, code, (raw or b'')[:60]))
            if code == 404 or (code == 403 and b'Invalid request' in (raw or b'')):
                # Errore del backend, non dell'host: inutile provarne altri.
                return None
        return None

    hosts = _hosts(refresh_hosts)
    parsed = _try(hosts[:2])
    if parsed is None and not refresh_hosts:
        # Gli host in cache potrebbero essere stati dismessi: rileggiamo gli asset.
        parsed = _try([h for h in _hosts(True) if h not in hosts[:2]][:2])
    if parsed is None:
        _FAIL_CACHE['ts'] = time.time()
        if cache_name:
            stale = _cache_read(cache_name, 0)
            if stale is not None:
                logger.info('streamcorner: provider %s: uso cache scaduta' % provider)
                return stale
        logger.error('streamcorner: provider %s non disponibile' % provider)
    else:
        # Solo una risposta fresca azzera lo stato di errore: una cache
        # scaduta non deve far ritentare la rete a ogni apertura del menu.
        _FAIL_CACHE['ts'] = 0
        if cache_name:
            _cache_write(cache_name, parsed)
    return parsed


def _channel_list():
    now = time.time()
    if _LIST_CACHE['data'] is not None and now - _LIST_CACHE['ts'] < _LIST_TTL:
        return _LIST_CACHE['data']

    data = _provider('channels')
    if data is not None:
        _LIST_CACHE['data'] = data
        _LIST_CACHE['ts'] = now
    return data


def _extra_list():
    """Elenco degli eventi live extra (dizionario gruppo -> lista)."""
    now = time.time()
    if _EXTRA_CACHE['data'] is not None and now - _EXTRA_CACHE['ts'] < _LIST_TTL:
        return _EXTRA_CACHE['data']

    data = _provider('extra')
    if data is not None:
        _EXTRA_CACHE['data'] = data
        _EXTRA_CACHE['ts'] = now
    return data


def _event_detail(stream_id, provider='extra'):
    """Dettaglio di un evento, con cache breve per (provider, stream_id)."""
    now = time.time()
    key = (provider, stream_id)
    cached = _EVENT_CACHE.get(key)
    if cached and now - cached[0] < _EVENT_TTL:
        return cached[1]

    data = _provider(provider, stream_id)
    if data is not None:
        _EVENT_CACHE[key] = (now, data)
    return data


_TEAM_SPLIT_RE = re.compile(r'\s+(?:vs\.?|@|at)\s+|\s+-\s+', re.I)


def _event_key(entry):
    """Chiave per unire lo stesso evento offerto da provider diversi.

    I vari gruppi "extra" usano nomi tipo "A vs B", "B at A" o "A - B":
    normalizziamo le squadre quando ci sono, altrimenti il nome.
    """
    home = (entry.get('home_team') or '').strip().lower()
    away = (entry.get('away_team') or '').strip().lower()
    if home and away:
        return u'teams:' + u'|'.join(sorted([home, away]))

    name = (entry.get('event_name') or '').strip().lower()
    parts = [p.strip() for p in _TEAM_SPLIT_RE.split(name) if p.strip()]
    if len(parts) > 1:
        return u'teams:' + u'|'.join(sorted(parts))
    return u'name:' + name


_TIME_ET_RE = re.compile(
    r'^\s*(\d{1,2})/(\d{1,2})/(\d{2,4})\s+'
    r'(\d{1,2}):(\d{2})\s*([AaPp][Mm])\s*ET\s*$')


def _us_dst(year, month, day):
    """True se la data cade nell'ora legale USA (EDT)."""
    if month < 3 or month > 11:
        return False
    if 3 < month < 11:
        return True
    if month == 3:
        # seconda domenica di marzo
        first_weekday = datetime.date(year, 3, 1).weekday()
        first_sunday = 1 + (6 - first_weekday) % 7
        return day >= first_sunday + 7
    # novembre: prima domenica
    first_weekday = datetime.date(year, 11, 1).weekday()
    first_sunday = 1 + (6 - first_weekday) % 7
    return day < first_sunday


def _et_to_epoch(text):
    """Converte "12/01/26 08:30PM ET" in epoch UTC."""
    match = _TIME_ET_RE.match(text or '')
    if not match:
        return 0
    month, day, year, hour, minute, ampm = match.groups()
    month, day, year = int(month), int(day), int(year)
    if year < 100:
        year += 2000
    hour, minute = int(hour), int(minute)
    if ampm.lower() == 'pm' and hour != 12:
        hour += 12
    elif ampm.lower() == 'am' and hour == 12:
        hour = 0
    offset = -4 if _us_dst(year, month, day) else -5
    try:
        value = datetime.datetime(
            year, month, day, hour, minute,
            tzinfo=datetime.timezone(datetime.timedelta(hours=offset)))
        return int(value.timestamp())
    except Exception:
        return 0


def _event_start(entry):
    """Inizio evento in epoch, provando tutti i campi disponibili."""
    for key in ('start_time', 'start_timestamp', 'timestamp'):
        value = entry.get(key)
        if value:
            try:
                return int(float(value))
            except (TypeError, ValueError):
                pass
    text = (entry.get('time_utc') or entry.get('game_timestamp') or '').strip()
    if text:
        try:
            parsed = datetime.datetime.fromisoformat(
                text.replace('Z', '+00:00'))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=datetime.timezone.utc)
            return int(parsed.timestamp())
        except Exception:
            pass
    return _et_to_epoch(entry.get('time_et') or entry.get('time'))


def _event_end(entry):
    """Fine evento in epoch, se il provider la fornisce."""
    for key in ('end_time', 'end_timestamp'):
        value = entry.get(key)
        if value:
            try:
                return int(float(value))
            except (TypeError, ValueError):
                pass
    return 0


def _event_time_text(event):
    """Orario dell'evento nel fuso orario del dispositivo.

    I provider espongono l'epoch UTC in start_time/timestamp: convertirlo
    nell'ora locale evita di mostrare l'orario ET del sito. Se l'epoch non e'
    disponibile si ricade sul testo originale (es. "LIVE").
    """
    start = event.get('start_time') or 0
    if start:
        try:
            return datetime.datetime.fromtimestamp(start).strftime('%d/%m %H:%M')
        except (ValueError, OSError, OverflowError):
            pass
    return str(event.get('time_et') or '').strip()


def _extra_events():
    """Eventi live aggregati per evento, con tutte le sorgenti dei gruppi."""
    now = time.time()
    if _EVENTS_CACHE['data'] is not None and now - _EVENTS_CACHE['ts'] < _LIST_TTL:
        return _EVENTS_CACHE['data']

    data = _extra_list()
    if data is None:
        return None

    events = {}
    order = []
    for group in sorted(data):
        entries = data.get(group)
        if not isinstance(entries, list):
            continue
        for entry in entries:
            if not isinstance(entry, dict):
                continue
            stream_id = entry.get('stream_id')
            if not stream_id:
                continue

            key = _event_key(entry)
            if key not in events:
                events[key] = {
                    'key': key,
                    'name': entry.get('event_name') or '',
                    'home_team': entry.get('home_team') or '',
                    'away_team': entry.get('away_team') or '',
                    'category': entry.get('category') or '',
                    'league': entry.get('league') or '',
                    'poster': entry.get('poster') or entry.get('hero_thumbnail') or '',
                    'start_time': _event_start(entry),
                    'end_time': entry.get('end_time') or 0,
                    'time_et': entry.get('time_et') or '',
                    'sources': [],
                }
                order.append(key)

            event = events[key]
            if not event.get('home_team'):
                event['home_team'] = entry.get('home_team') or ''
            if not event.get('away_team'):
                event['away_team'] = entry.get('away_team') or ''
            if not event['poster']:
                event['poster'] = entry.get('poster') or entry.get('hero_thumbnail') or ''
            if not event['league']:
                event['league'] = entry.get('league') or ''
            if not event['start_time']:
                event['start_time'] = _event_start(entry)
            if not event['end_time']:
                event['end_time'] = entry.get('end_time') or 0

            event['sources'].append({
                'provider': 'extra',
                'group': group,
                'stream_id': stream_id,
                'name': entry.get('event_name') or '',
            })

    result = [events[key] for key in order]
    _EVENTS_CACHE['data'] = result
    _EVENTS_CACHE['ts'] = now
    return result


# Categorie che non sono eventi sportivi (canali 24/7 e simili).
_NON_SPORT_CATEGORIES = (
    '24/7 STREAMS', 'TV SHOWS', 'ENTERTAINMENT', 'MOVIES', 'NEWS', 'MUSIC')

# Stessa finestra usata dal filtro LIVE della Home del sito: un evento e'
# considerato in corso se iniziato da al massimo 3h30m (o se il testo dice
# esplicitamente LIVE).
_HOME_LIVE_WINDOW = 12600
_HOME_STATUS_RANK = {'live': 3, 'soon': 2, 'unknown': 1, 'ended': 0}

_TEAM_NOISE = set((
    'vs', 'v', 'at', 'the', 'of', 'and', 'fc', 'afc', 'nfc', 'club',
    'de', 'del', 'la', 'el', 'vs.', 'match'))


def _team_tokens(text):
    """Parole significative di una squadra, per unire nomi abbreviati."""
    text = unicodedata.normalize('NFKD', text or '')
    text = text.encode('ascii', 'ignore').decode('ascii').lower()
    text = re.sub(r'[^0-9a-z]+', ' ', text)
    return set(word for word in text.split()
               if word and word not in _TEAM_NOISE and not word.isdigit())


def _event_teams(event):
    """Le due squadre dell'evento come insiemi di parole."""
    home = (event.get('home_team') or '').strip()
    away = (event.get('away_team') or '').strip()
    if home and away:
        return [_team_tokens(away), _team_tokens(home)]
    name = event.get('name') or event.get('event_name') or ''
    parts = [part.strip() for part in _TEAM_SPLIT_RE.split(name)
             if part.strip()]
    if len(parts) >= 2:
        return [_team_tokens(parts[0]), _team_tokens(parts[1])]
    return []


def _teams_match(one, two):
    """True se due nomi di squadra indicano la stessa squadra."""
    if not one or not two:
        return False
    if one <= two or two <= one:
        return True
    shared = len(one & two)
    union = len(one | two)
    return shared >= 2 and union and float(shared) / union >= 0.5


def _events_match(one, two):
    """True se due eventi sono la stessa partita, anche con nomi diversi."""
    start_one = one.get('start_time') or 0
    start_two = two.get('start_time') or 0
    if not start_one or not start_two:
        return False
    if abs(start_one - start_two) > 20 * 60:
        return False
    teams_one = _event_teams(one)
    teams_two = _event_teams(two)
    if len(teams_one) < 2 or len(teams_two) < 2:
        return False
    # Home/away possono essere invertiti tra provider diversi.
    return ((_teams_match(teams_one[0], teams_two[0]) and
             _teams_match(teams_one[1], teams_two[1])) or
            (_teams_match(teams_one[0], teams_two[1]) and
             _teams_match(teams_one[1], teams_two[0])))


def _home_list():
    """Liste grezze dei provider della Home, lette in parallelo."""
    now = time.time()
    if _HOME_CACHE['data'] is not None and now - _HOME_CACHE['ts'] < _HOME_LIST_TTL:
        return _HOME_CACHE['data']

    # Una sola lettura degli host: evita che i thread facciano discovery
    # concorrente.
    _hosts()

    def _fetch(provider):
        try:
            return provider, _provider(provider)
        except Exception as exc:
            logger.error('streamcorner: home %s: %s' % (provider, exc))
            return provider, None

    data = {}
    with ThreadPoolExecutor(max_workers=len(_HOME_PROVIDERS)) as pool:
        for provider, entries in pool.map(_fetch, _HOME_PROVIDERS):
            if isinstance(entries, list) and entries:
                data[provider] = entries

    if data:
        _HOME_CACHE['data'] = data
        _HOME_CACHE['ts'] = now
        return data
    return _HOME_CACHE['data'] or {}


def _is_sport_entry(entry, provider):
    """True se la categoria rappresenta un evento sportivo."""
    category = (entry.get('category') or '').strip().upper()
    if provider == 'nba' and not category:
        # Il provider NBA non espone la categoria: sono tutte partite.
        return True
    if not category:
        return False
    return category not in _NON_SPORT_CATEGORIES


def _home_status(entry, now=None):
    """Stato live con la stessa regola del filtro LIVE della Home.

    'live', 'soon', 'ended' oppure 'unknown'.
    """
    now = now or time.time()
    start = _event_start(entry)
    end = _event_end(entry)

    if start:
        if now < start - 60:
            return 'soon'
        if end and now > end:
            return 'ended'
        if end and now >= start - 60:
            return 'live'

    status = str(entry.get('game_status') or entry.get('status') or
                 entry.get('time') or '').strip().lower()
    if 'final' in status or 'finished' in status:
        return 'ended'

    stage = str(entry.get('event_stage') or entry.get('airing_type')
                or '').strip().lower()
    live_words = ('qtr', 'quarter', 'half', 'live', 'in progress',
                  'q1', 'q2', 'q3', 'q4', 'ot')
    if (stage == 'live' or status == 'in' or
            any(word in status for word in live_words)):
        return 'live'
    if (entry.get('live') is True or entry.get('is_live') is True or
            entry.get('is_listing_live') is True):
        return 'live'

    text = str(entry.get('time_et') or entry.get('time') or '').strip()
    if 'live' in text.lower():
        return 'live'

    if start:
        diff = now - start
        if diff < -60:
            return 'soon'
        if diff <= _HOME_LIVE_WINDOW:
            return 'live'
        return 'ended'
    return 'unknown'


def _home_event(entry, provider, now):
    """Normalizza una entry di un provider Home in un evento comune."""
    stream_id = entry.get('stream_id') or entry.get('game_id')
    if stream_id in (None, ''):
        return None
    stream_id = str(stream_id).strip()
    if not stream_id or not _is_sport_entry(entry, provider):
        return None
    if _is_vip(entry):
        return None

    name = (entry.get('event_name') or entry.get('title') or '').strip()
    home = (entry.get('home_team') or '').strip()
    away = (entry.get('away_team') or '').strip()
    if not name and home and away:
        name = '%s vs %s' % (away, home)
    if not name:
        return None

    category = (entry.get('category') or '').strip()
    if not category and provider == 'nba':
        category = 'BASKETBALL'

    return {
        'key': _event_key(entry),
        'name': name,
        'home_team': home,
        'away_team': away,
        'category': category,
        'league': entry.get('league') or '',
        'poster': entry.get('poster') or entry.get('hero_thumbnail') or '',
        'start_time': _event_start(entry),
        'end_time': _event_end(entry),
        'time_et': entry.get('time_et') or entry.get('time') or '',
        'status': _home_status(entry, now),
        'sources': [{
            'provider': provider,
            'stream_id': stream_id,
            'name': name,
        }],
    }


def _merge_event(target, event):
    """Unisce due eventi uguali mantenendo lo stato piu' favorevole."""
    if (_HOME_STATUS_RANK.get(event.get('status'), 0) >
            _HOME_STATUS_RANK.get(target.get('status'), 0)):
        target['status'] = event.get('status')
    # Preferisci il nome piu' completo (es. "Calgary Flames" a "Flames").
    if len(event.get('name') or '') > len(target.get('name') or ''):
        target['name'] = event.get('name')
    for field in ('poster', 'league', 'time_et', 'category',
                  'home_team', 'away_team'):
        if not target.get(field) and event.get(field):
            target[field] = event[field]
    start = event.get('start_time') or 0
    if start and (not target.get('start_time') or start < target['start_time']):
        target['start_time'] = start
    if not target.get('end_time') and event.get('end_time'):
        target['end_time'] = event['end_time']
    for source in event.get('sources') or []:
        if not any(s.get('provider') == source.get('provider') and
                   s.get('stream_id') == source.get('stream_id')
                   for s in target['sources']):
            target['sources'].append(source)


def _home_events(include_ended=False):
    """Eventi sportivi Home, arricchiti con le sorgenti della scheda Extra.

    Gli eventi gia' finiti vengono scartati prima del merge: i menu usano solo
    live e in programma, e su hardware lento il confronto O(n^2) tra tutti gli
    eventi della giornata si sente. Un evento finito non puo' diventare live
    unendolo a un duplicato di un altro provider.
    """
    data = _home_list()
    if not data:
        return None

    now = time.time()
    merged = []
    for provider in _HOME_PROVIDERS:
        for entry in data.get(provider) or []:
            if not isinstance(entry, dict):
                continue
            event = _home_event(entry, provider, now)
            if event is None:
                continue
            if not include_ended and event.get('status') == 'ended':
                continue
            target = None
            for candidate in merged:
                if _events_match(candidate, event):
                    target = candidate
                    break
            if target is None:
                merged.append(event)
            else:
                _merge_event(target, event)

    return merged


def _merge_extra_sources(events):
    """Aggiunge alle voci le sorgenti del provider Extra che combaciano.

    E' volutamente separata da _home_events: la lista deve restare veloce e
    non pagare la decifratura della lista Extra (centinaia di KB). Viene
    chiamata solo quando servono davvero piu' sorgenti (apertura evento).
    """
    extra = _extra_events()
    if not extra:
        return False

    changed = False
    for extra_event in extra:
        target = None
        for candidate in events:
            if _events_match(candidate, extra_event):
                target = candidate
                break
        if target is None:
            continue
        for source in extra_event.get('sources') or []:
            stream_id = source.get('stream_id')
            if not stream_id:
                continue
            provider = source.get('provider') or 'extra'
            if any(s.get('provider') == provider and
                   s.get('stream_id') == stream_id
                   for s in target['sources']):
                continue
            target['sources'].append({
                'provider': provider,
                'group': source.get('group') or '',
                'stream_id': stream_id,
                'name': source.get('name') or target.get('name') or '',
            })
            changed = True
    return changed


# Durata plausibile (secondi) usata quando il provider non fornisce end_time,
# per non mostrare come "in diretta" eventi iniziati molte ore prima.
_EVENT_DURATIONS = {
    'soccer': 3 * 3600,
    'basketball': 3 * 3600,
    'ice hockey': 3 * 3600,
    'football': 3 * 3600 + 30 * 60,
    'baseball': 3 * 3600 + 30 * 60,
    'snooker': 4 * 3600,
    'tennis': 5 * 3600,
    'cricket': 7 * 3600,
    'golf': 7 * 3600,
}
_EVENT_DEFAULT_DURATION = 3 * 3600
_EVENT_GRACE = 15 * 60


def _event_duration(event):
    category = (event.get('category') or '').strip().lower()
    return _EVENT_DURATIONS.get(category, _EVENT_DEFAULT_DURATION)


def _event_status(event):
    """'live', 'soon', 'unknown' oppure 'ended' se l'evento e' finito."""
    now = time.time()
    start = event.get('start_time') or 0
    end = event.get('end_time') or 0
    if not start:
        return 'unknown'
    if now < start - 900:
        return 'soon'
    limit = end if end else start + _event_duration(event)
    if now > limit + _EVENT_GRACE:
        return 'ended'
    return 'live'


def _notify(message):
    try:
        from platformcode import platformtools
        platformtools.dialog_notification('StreamCorner', message)
    except Exception:
        pass


# ============================================================
# Parsing (schema non documentato: si adatta a piu' forme)
# ============================================================

_NAME_KEYS = ('event_name', 'name', 'title', 'channel_name', 'channelName',
              'channel', 'label', 'event', 'game')
_SOURCE_KEYS = ('source_name', 'sourceName', 'server', 'source', 'quality',
                'host', 'provider', 'type', 'label')
_ID_KEYS = ('stream_id', 'streamId', 'channel_id', 'channelId', 'id', 'slug', 'key')
_LOGO_KEYS = ('logo', 'logo_url', 'logoUrl', 'image', 'image_url', 'imageUrl',
              'icon', 'poster', 'poster_url', 'thumbnail', 'thumb')
_PLOT_KEYS = ('description', 'plot', 'summary', 'synopsis', 'subtitle', 'category')

# Le sorgenti del sito non sono URL diretti ma player embed con un token
# (?p=<base32>). Il token e' il JSON {"name","stream_url","keys"} cifrato con
# una XOR su chiave fissa e uno shift additivo: decodificarlo in Python evita
# di eseguire il JavaScript offuscato della pagina.
_EMBED_KEY = b'0000@streamcorner@0000'
_EMBED_SALT = 0x4b

_IMAGE_EXT_RE = re.compile(r'\.(?:png|jpe?g|webp|gif|svg|ico|bmp|avif)(?:$|[?#])', re.I)
# Proxy di immagini (wsrv.nl, serveproxy...) che nascondono l'estensione vera
# nel parametro url=: non sono mai sorgenti riproducibili.
_IMAGE_PROXY_RE = re.compile(
    r'(?:wsrv\.nl|images\.weserv\.nl|serveproxy\.com|imageproxy|/img\?|/image\?)',
    re.I)


def _is_image_url(url):
    """True se l'URL punta a un'immagine (anche via proxy con query)."""
    if _IMAGE_EXT_RE.search(url):
        return True
    if _IMAGE_PROXY_RE.search(url):
        return True
    # Estensione nascosta nel parametro url= (percent-encoded o meno).
    match = re.search(r'[?&](?:url|src|image)=([^&]+)', url, re.I)
    if match:
        if _IMAGE_EXT_RE.search(unquote(match.group(1))):
            return True
    return False

# Le sorgenti DASH sono ClearKey (kid:key): inputstream.adaptive le decifra
# senza CDM, quindi le teniamo (a differenza di Widevine). Se un dispositivo
# non le supporta, l'HLS in chiaro resta comunque disponibile.
_ALLOW_CLEARKEY = True
_CLEARKEY_DRM = 'org.w3.clearkey'

_VIP_KEYS = ('vip', 'is_vip', 'isVip', 'vip_only', 'vipOnly', 'premium',
             'is_premium', 'isPremium', 'patron', 'members_only', 'membersOnly',
             'locked', 'protected')
_TIER_KEYS = ('access', 'tier', 'badge', 'plan', 'source_type', 'sourceType', 'label', 'tag')

_URL_RE = re.compile(r'^https?://[^\s<>"\']+$', re.I)


def _first(data, keys, stringify=False):
    for key in keys:
        value = data.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
        if stringify and isinstance(value, (int, float)):
            return str(int(value))
    return ''


def _is_url(value):
    return bool(_URL_RE.match(value))


def _is_vip(data):
    for key in _VIP_KEYS:
        value = data.get(key)
        if value is True:
            return True
        if isinstance(value, (int, float)) and value == 1:
            return True
        if isinstance(value, str) and value.strip().lower() in (
                'true', '1', 'yes', 'vip', 'premium', 'only'):
            return True
    for key in _TIER_KEYS:
        value = data.get(key)
        if isinstance(value, str) and 'vip' in value.lower():
            return True
    return False


def _playable(url):
    low = url.lower()
    if '.mpd' in low.split('?')[0]:
        return False
    for word in ('widevine', 'cenc', 'playready', 'drm'):
        if word in low:
            return False
    return True


# Player che costruiscono il flusso con JavaScript offuscato: nell'HTML non
# c'e' alcun URL media e serve eseguire il browser per ottenerlo. Le pagine
# Home (amazon/taifood) e il resolver di cinevid non sono quindi risolvibili
# in Python e vanno nascosti invece di mostrare un server che poi fallisce.
# getsugatensho.sbs copre anche i wrapper amazon.com.* e sportsembed.*, che
# espongono un token verso manifest DASH quasi sempre protetti (cenc/DRM);
# pandecocogaming.sbs usa lo stesso schema (token -> DASH cenc).
_JS_ONLY_EMBED_HOSTS = (
    'getsugatensho.sbs',
    'pandecocogaming.sbs',
    'taifood-blog.asia',
    'cinevid.sbs',
)

# HLS "mimetizzato" in immagini (segmenti .png/.webp): ora supportato dal
# proxy locale (vedi la sezione "Proxy locale" piu' sotto), quindi questi
# host non vanno piu' nascosti.
_IMAGE_HLS_HOSTS = ()

# Embed che non portano a un flusso riproducibile: 104game non espone alcun
# media, streamec risolve verso edgestream3.pro che risponde 403 a ogni
# richiesta, streambetter mostra una pagina vuota senza player. candyshop/
# embedme non sono piu' qui: il 403 era causato dal token di scadenza
# (\u0026e=...) perso in fase di parsing, ora gestito da _decode_js_escapes().
# Se edgestream3 torna disponibile basta togliere l'host da questa lista.
_CDN_BLOCKED_HOSTS = (
    '104game.click',
    'streamec.st',
    'edgestream3.pro',
    'streambetter.cyou',
)

_UNSUPPORTED_EMBED_HOSTS = (_JS_ONLY_EMBED_HOSTS + _IMAGE_HLS_HOSTS +
                            _CDN_BLOCKED_HOSTS)


def _host_in(url, hosts):
    try:
        host = urlparse(url).netloc.lower().split('@')[-1].split(':')[0]
    except Exception:
        return False
    return any(host == bad or host.endswith('.' + bad) for bad in hosts)


def _source_supported(stream):
    """True se la sorgente evento e' riproducibile con questo addon.

    Filtro volutamente statico (nessuna richiesta di rete) per non rallentare
    la lista: scarta VIP, player solo-JS e manifest DRM/DASH. Gli HLS fatti
    di immagini non sono piu' esclusi: il proxy locale li decodifica.
    """
    if not isinstance(stream, dict) or _is_vip(stream):
        return False
    embed = (stream.get('embed_url') or '').strip()
    if not embed:
        return False
    if _host_in(embed, _JS_ONLY_EMBED_HOSTS):
        return False
    if _host_in(embed, _IMAGE_HLS_HOSTS):
        return False
    if _host_in(embed, _CDN_BLOCKED_HOSTS):
        return False
    path = embed.split('?')[0].lower()
    if path.endswith('.mpd'):
        return False
    if any(word in path for word in ('widevine', 'cenc', 'playready', 'drm')):
        return False
    return True


def _decode_token(token):
    """Decodifica il parametro ?p= degli embed in {name, stream_url, keys}.

    Il token e' base32 di ((char ^ key[i%22]) + 0x4b) & 0xff: nessun JS.
    """
    token = (token or '').strip()
    if not token:
        return None
    try:
        raw = base64.b32decode(token.upper() + '=' * ((-len(token)) % 8))
    except Exception:
        return None

    key = bytearray(_EMBED_KEY)
    size = len(key)
    clear = bytearray(len(raw))
    for index, value in enumerate(bytearray(raw)):
        clear[index] = ((value - _EMBED_SALT) & 0xff) ^ key[index % size]

    try:
        data = json.loads(clear.decode('utf-8'))
    except Exception as exc:
        logger.error('streamcorner: token embed non valido: %s' % exc)
        return None
    return data if isinstance(data, dict) else None


def _embed_token(url):
    if 'p=' not in url:
        return ''
    return url.split('p=', 1)[1].split('&', 1)[0]


def _entries(data):
    """Estrae la lista di canali da una risposta di forma sconosciuta."""
    if isinstance(data, list):
        return [entry for entry in data if isinstance(entry, dict)]
    if not isinstance(data, dict):
        return []

    for key in ('channels', 'data', 'items', 'results', 'list', 'streams',
                'events', 'games'):
        value = data.get(key)
        if isinstance(value, list):
            entries = [entry for entry in value if isinstance(entry, dict)]
            if entries:
                return entries
        elif isinstance(value, dict):
            entries = _entries(value)
            if entries:
                return entries

    collected = []
    _collect_entries(data, collected, 0)
    return collected


def _collect_entries(obj, out, depth):
    if depth > 6:
        return
    if isinstance(obj, dict):
        if _first(obj, _NAME_KEYS) or _first(obj, _ID_KEYS, stringify=True):
            out.append(obj)
            return
        for value in obj.values():
            _collect_entries(value, out, depth + 1)
    elif isinstance(obj, list):
        for value in obj:
            _collect_entries(value, out, depth + 1)


def _walk_streams(obj, out, label='', vip=False, depth=0):
    """Raccoglie tutte le URL http(s) con l'etichetta del dizionario vicino."""
    if depth > 8:
        return
    if isinstance(obj, dict):
        local_label = _first(obj, _NAME_KEYS)
        local_label = local_label or _first(obj, _SOURCE_KEYS)
        local_vip = vip or _is_vip(obj)
        for key, value in obj.items():
            if isinstance(value, str) and _is_url(value):
                if _is_image_url(value):
                    # poster/loghi: non sono sorgenti riproducibili
                    continue
                out.append({'name': local_label or label or key,
                            'url': value,
                            'vip': local_vip})
            else:
                _walk_streams(value, out, local_label or label, local_vip, depth + 1)
    elif isinstance(obj, list):
        for value in obj:
            _walk_streams(value, out, label, vip, depth + 1)


def _streams(data, include_drm=None):
    # include_drm=None  -> solo sorgenti riproducibili ora (chiaro o ClearKey)
    # include_drm=True  -> includi anche i .mpd protetti senza chiavi (solo DRM)
    # include_drm=False -> escludi qualsiasi sorgente DRM
    found = []
    _walk_streams(data, found, '', False, 0)

    streams = []
    seen = set()
    for entry in found:
        raw_url = entry['url']
        url = raw_url
        name = entry['name']
        keys = ''
        embed = ''

        token = _embed_token(raw_url)
        if token:
            config = _decode_token(token)
            if config is None:
                continue
            embed = raw_url
            url = (config.get('stream_url') or '').strip()
            keys = (config.get('keys') or '').strip()
            if not name or name == 'embed_url':
                name = (config.get('name') or '').strip() or name

        if not url or not _is_url(url):
            continue
        if (_host_in(url, _UNSUPPORTED_EMBED_HOSTS) or
                _host_in(raw_url, _UNSUPPORTED_EMBED_HOSTS)):
            # Player solo-JS, HLS di immagini o CDN che risponde 403.
            continue
        is_dash = '.mpd' in url.lower().split('?')[0]
        drm = bool(keys) or not _playable(url)
        if entry['vip']:
            continue
        if drm:
            if include_drm is False:
                continue
            if include_drm is None:
                # Riproducibile solo se e' un DASH con chiavi ClearKey.
                if not (is_dash and keys and _ALLOW_CLEARKEY):
                    continue
        if url in seen:
            continue
        seen.add(url)
        streams.append({'name': name, 'url': url, 'embed': embed, 'vip': False,
                        'drm': drm, 'keys': keys})
    return streams


def _play_url(stream):
    """URL da passare a findvideos: l'embed originale (con token) se c'e'."""
    return stream.get('embed') or stream['url']


# ============================================================
# Risoluzione degli embed degli eventi live
# ============================================================
#
# Gli eventi "extra" non usano il token dei canali 24/7: ogni provider ha il
# proprio player. Qui seguiamo la catena di iframe e riconosciamo i formati
# gia' visti (HLS diretto, playbackURL offuscato, player Clappr con segmenti
# PNG). Quando la sorgente e' direttamente riproducibile la passiamo a Kodi,
# altrimenti mostriamo un avviso invece di un errore.

_MEDIA_EXT_RE = re.compile(r'\.(?:m3u8|mpd|ts|mp4)$', re.I)
_MEDIA_URL_RE = re.compile(
    r'https?://[^\s"\'<>\\]+\.(?:m3u8|mpd|ts|mp4)(?:\?[^\s"\'<>\\]*)?', re.I)
_IFRAME_RE = re.compile(r'<iframe[^>]+src=["\']([^"\']+)["\']', re.I)
_JSON_SOURCE_RE = re.compile(r'"source"\s*:\s*"([^"]+)"')
_JS_SOURCE_RE = re.compile(r'\b(?:source|file|src)\s*:\s*["\']([^"\']+)["\']', re.I)


def _origin(url):
    parts = urlparse(url)
    if not parts.scheme or not parts.netloc:
        return ''
    return '%s://%s' % (parts.scheme, parts.netloc)


def _looks_media(url):
    try:
        path = urlparse(url).path
    except Exception:
        path = url.split('?')[0]
    return bool(_MEDIA_EXT_RE.search(path or ''))


def _fetch_text(url, referer, timeout=15):
    try:
        page = httptools.downloadpage(
            url,
            headers={'User-Agent': UA, 'Referer': referer or _origin(url) + '/',
                     'Accept': 'text/html,application/xhtml+xml,*/*'},
            timeout=timeout, alfa_s=True, ignore_response_code=True)
        code = getattr(page, 'code', 0)
        if isinstance(code, int) and code >= 400:
            logger.error('streamcorner: embed %s -> HTTP %s' % (url[:80], code))
            return ''
        data = page.data or ''
    except Exception as exc:
        logger.error('streamcorner: embed %s: %s' % (url[:80], exc))
        return ''
    if isinstance(data, bytes):
        try:
            data = data.decode('utf-8', 'replace')
        except Exception:
            data = ''
    return data or ''


def _media_ok(url, referer):
    """Verifica veloce che il flusso risponda davvero al nostro client.

    Evita di passare a Kodi URL che il server rifiuta (403/connection closed),
    che altrimenti produrrebbero un errore di riproduzione.
    """
    try:
        page = httptools.downloadpage(
            url,
            headers={'User-Agent': UA, 'Referer': referer or _origin(url) + '/',
                     'Accept': '*/*'},
            timeout=12, alfa_s=True, ignore_response_code=True)
    except Exception as exc:
        logger.error('streamcorner: media %s: %s' % (url[:80], exc))
        return False

    code = getattr(page, 'code', 0)
    data = getattr(page, 'data', '') or ''
    if isinstance(code, int) and code >= 400:
        return False
    if not data:
        return False

    if url.split('?')[0].lower().endswith('.m3u8'):
        if isinstance(data, bytes):
            data = data.decode('utf-8', 'replace')
        return '#EXTM3U' in data
    return True


def _decode_playback_url(html):
    """Ricostruisce il playbackURL offuscato di streamxhd1 (base64 + shift)."""
    if 'playbackURL' not in html:
        return ''
    match = re.search(
        r'playbackURL\s*=\s*""\s*,\s*(\w+)\s*=\s*\[\][^;]*;\s*\1\s*=\s*(\[\[.*?\]\]);',
        html, re.S)
    if not match:
        return ''
    items = re.findall(r'\[\s*(\d+)\s*,\s*"([^"]+)"\s*\]', match.group(2))
    kmatch = re.search(r'var\s+k\s*=\s*(\w+)\(\)\s*\+\s*(\w+)\(\)', html)
    if not items or not kmatch:
        return ''

    total = 0
    for name in kmatch.groups():
        fmatch = re.search(
            r'function\s+' + re.escape(name) + r'\s*\(\s*\)\s*\{\s*return\s+(\d+)\s*;?\s*\}',
            html)
        if not fmatch:
            return ''
        total += int(fmatch.group(1))

    chars = []
    for _, encoded in sorted(items, key=lambda pair: int(pair[0])):
        try:
            raw = base64.b64decode(encoded + '=' * ((-len(encoded)) % 4)).decode('latin-1')
        except Exception:
            continue
        digits = re.sub(r'\D', '', raw)
        if not digits:
            continue
        value = (int(digits) - total) & 0xffff
        chars.append(chr(value))
    media = ''.join(chars)
    return media if _is_url(media) else ''


_UNICODE_ESCAPE_RE = re.compile(r'\\u([0-9a-fA-F]{4})')


def _unicode_escape(match):
    """Converte una sequenza \\uXXXX nel carattere corrispondente."""
    code = int(match.group(1), 16)
    if 0xD800 <= code <= 0xDFFF:
        return match.group(0)
    return chr(code)


def _decode_js_escapes(text):
    """Ripristina gli escape JS/JSON usati dentro gli URL firmati.

    Alcuni player scrivono il token come "\\u0026e=..." (cioe' "&e=..."):
    senza questa decodifica la regex dell'URL si ferma al backslash, la
    scadenza sparisce e il CDN risponde 403. Gestiamo anche "\\/" e "&amp;".
    """
    if not text:
        return ''
    text = _UNICODE_ESCAPE_RE.sub(_unicode_escape, text)
    return text.replace('\\/', '/').replace('&amp;', '&')


def _find_media_in_html(html, base_url):
    """Cerca un URL media (m3u8/mpd/ts/mp4) dentro una pagina."""
    html = _decode_js_escapes(html)

    for match in _JSON_SOURCE_RE.finditer(html):
        value = match.group(1)
        if _looks_media(value):
            return urljoin(base_url, value)

    for match in _JS_SOURCE_RE.finditer(html):
        value = match.group(1)
        if _looks_media(value):
            return urljoin(base_url, value)

    match = _MEDIA_URL_RE.search(html)
    if match:
        return match.group(0)
    return ''


def _is_png_playlist(media_url, referer):
    """True se l'HLS e' "mimetizzato" in immagini (segmenti .png/.image).

    In quel caso il flusso va servito dal proxy locale, che decodifica i
    segmenti in MPEG-TS. Per gli host noti (embedme.cfd) non serve scaricare
    la playlist: lo si capisce dall'URL.
    """
    if 'embedme.cfd' in media_url:
        return True
    if not media_url.lower().split('?')[0].endswith('.m3u8'):
        return False
    text = _fetch_text(media_url, referer, timeout=12)
    for line in (text or '').splitlines():
        line = line.strip()
        if not line or line.startswith('#'):
            continue
        low = line.lower()
        if low.endswith('.png') or '.png?' in low or '.image?' in low or 'tiktokcdn' in low:
            return True
    return False


def _resolve_embed(url, depth=0, seen=None, referer=None):
    """Risolve un embed in (media_url, referer, origin) oppure None.

    Il referer restituito e' l'origine della pagina che contiene davvero il
    flusso (per gli iframe Clappr e' clappr.embedme.cfd, non il parent), che
    e' quello richiesto dal CDN.
    """
    if not url:
        return None
    url = url.strip()
    if url.startswith('//'):
        url = 'https:' + url
    if not url.startswith('http'):
        return None
    if seen is None:
        seen = set()
    if url in seen or depth > 3:
        return None
    seen.add(url)

    origin = _origin(url)
    page_referer = referer or (origin + '/')

    # 1) L'URL contiene gia' il flusso come parametro (es. ?url=<m3u8>).
    query = parse_qs(urlparse(url).query)
    for key in ('url', 'liveUrl', 'src', 'stream'):
        candidate = (query.get(key) or [''])[0]
        if candidate and _looks_media(candidate):
            page = _fetch_text(url, page_referer)
            player = re.search(r'https?://(player\.[^/"\'\s]+)/', page or '')
            if player:
                page_referer = player.group(0)
            return candidate, page_referer, _origin(candidate)

    html = _fetch_text(url, page_referer)
    if not html:
        return None

    # 2) playbackURL costruito in JavaScript (streamxhd1).
    media = _decode_playback_url(html)
    if media:
        return media, origin + '/', origin

    # 3) Flusso gia' presente nella pagina (player-options, source:, ecc.).
    media = _find_media_in_html(html, url)
    if media:
        return media, origin + '/', origin

    # 4) Segui gli iframe (fino a 3 livelli), mantenendo la pagina padre
    #    come referer: molti player lo richiedono.
    for src in _IFRAME_RE.findall(html):
        src = urljoin(url, src)
        resolved = _resolve_embed(src, depth + 1, seen, referer=origin + '/')
        if resolved:
            return resolved
    return None


# ============================================================
# Proxy locale per HLS "mimetizzato" in immagini (PNG/WebP)
# ============================================================
#
# Alcuni provider (embedme.cfd per gli eventi ESPN) servono i segmenti
# MPEG-TS dentro PNG: inputstream.adaptive non li capisce. Il proxy scarica
# la playlist con il Referer giusto, riscrive i segmenti verso 127.0.0.1 e
# li decodifica in TS prima di consegnarli al player.
#
# La decodifica (KWP1 / TS / TIKTIKPX+gzip) e' in core/pngsegment.py,
# derivata dal decoder del canale TimStreams. Cache e prefetch evitano di far
# aspettare il player a ogni segmento, cosa importante sui dispositivi lenti.

_PROXY_LOCK = threading.Lock()
_SEGMENT_LOCK = threading.Lock()
_SEGMENT_CACHE = OrderedDict()
# La playlist contiene al massimo 7-8 segmenti: la cache deve poterli tenere
# tutti, altrimenti si rischia di riscaricare un segmento ancora in lista.
_SEGMENT_CACHE_MAX = 8
_SEGMENT_EVENTS = {}

# Durata (#EXTINF) dei segmenti della finestra corrente, per il diagnostico
# di banda condiviso: la chiave e' l'URL assoluto del segmento.
_DURATIONS_LOCK = threading.Lock()
_SEGMENT_DURATIONS = OrderedDict()
_SEGMENT_DURATIONS_MAX = 128

# Precaricamento: due thread sovrappongono rete e decodifica, cosi' mentre uno
# prepara un segmento l'altro sta gia' scaricando il successivo.
_PREFETCH_COND = threading.Condition()
_PREFETCH_QUEUE = deque()
_PREFETCH_THREADS = []
_PREFETCH_WORKERS = 2
_PREFETCH_MAX = 6

# Ultima playlist valida: adaptive la richiede spesso, ma gli URL dei segmenti
# hanno una firma che cambia nel tempo. Una cache breve evita richieste inutili
# senza servire una finestra troppo vecchia.
_PLAYLIST_LOCK = threading.Lock()
_PLAYLIST = {'text': '', 'base': '', 'fetched': 0.0}
_PLAYLIST_TTL = 1.5

_PROXY = {
    'server': None,
    'port': 0,
    'sid': '',
    'media_url': '',
    'referer': '',
}

_LOCAL = threading.local()
_DNS_LOCK = threading.Lock()
_DNS_NOTICE = False


def _install_dns_override():
    """Attiva l'override DNS anche per le sessioni requests del proxy."""
    global _DNS_NOTICE

    with _DNS_LOCK:
        try:
            from core import resolverdns
            resolverdns.install_dns_override()
        except Exception as exc:
            if not _DNS_NOTICE:
                _DNS_NOTICE = True
                logger.info('streamcorner: override DNS non disponibile (%s)' % exc)


def _session():
    session = getattr(_LOCAL, 'session', None)
    if session is None and requests is not None:
        _install_dns_override()
        session = requests.Session()
        session.verify = False
        session.headers.update({'User-Agent': UA})
        _LOCAL.session = session
    return session


def _http_get(url, referer=None, timeout=(5, 20)):
    session = _session()
    if session is None:
        raise RuntimeError('requests non disponibile')
    headers = {'Accept': '*/*'}
    if referer:
        headers['Referer'] = referer
    return session.get(url, headers=headers, timeout=timeout)


def _remember_durations(text, base_url):
    """Memorizza la durata dichiarata di ogni segmento della playlist."""
    entries = []
    duration = 0.0
    for line in (text or '').splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        if stripped.startswith('#EXTINF:'):
            try:
                duration = float(stripped[8:].split(',')[0])
            except (TypeError, ValueError):
                duration = 0.0
            continue
        if stripped.startswith('#'):
            continue
        if duration > 0:
            entries.append((urljoin(base_url, stripped), duration))
        duration = 0.0
    if not entries:
        return
    with _DURATIONS_LOCK:
        for url, length in entries:
            _SEGMENT_DURATIONS[url] = length
            _SEGMENT_DURATIONS.move_to_end(url)
        while len(_SEGMENT_DURATIONS) > _SEGMENT_DURATIONS_MAX:
            _SEGMENT_DURATIONS.popitem(last=False)


def _segment_duration(url):
    """Durata dichiarata del segmento, 0 se non e' nella finestra nota."""
    with _DURATIONS_LOCK:
        return _SEGMENT_DURATIONS.get(url, 0.0)


def _proxy_fetch_playlist(force=False):
    """Legge la playlist con il Referer corretto (cache brevissima)."""
    now = time.time()
    with _PLAYLIST_LOCK:
        if (not force and _PLAYLIST['text']
                and now - _PLAYLIST['fetched'] < _PLAYLIST_TTL):
            return _PLAYLIST['text'], _PLAYLIST['base']
        media_url = _PROXY.get('media_url') or ''
        referer = _PROXY.get('referer') or ''

    if not media_url:
        raise IOError('playlist non impostata')

    try:
        response = _http_get(media_url, referer=referer, timeout=(4, 10))
        response.raise_for_status()
        text = response.text or ''
        if '#EXTM3U' not in text:
            raise IOError('risposta non HLS')
        base = response.url or media_url
    except Exception:
        # Un errore transitorio non deve interrompere la riproduzione: se
        # abbiamo una finestra recente continuiamo a servirla, il player
        # riprovera' al prossimo aggiornamento.
        with _PLAYLIST_LOCK:
            if _PLAYLIST['text']:
                return _PLAYLIST['text'], _PLAYLIST['base']
        raise

    with _PLAYLIST_LOCK:
        _PLAYLIST['text'] = text
        _PLAYLIST['base'] = base
        _PLAYLIST['fetched'] = time.time()
    _remember_durations(text, base)
    return text, base


def _proxy_rewrite_playlist(text, base_url, prefix):
    """Riscrive gli URL della playlist verso il proxy locale."""
    is_master = '#EXT-X-STREAM-INF' in text or '#EXT-X-MEDIA:' in text
    output = []

    for line in (text or '').splitlines():
        stripped = line.strip()
        if not stripped:
            continue

        if stripped.startswith('#'):
            def replace_uri(match):
                uri = match.group(2)
                if not uri or uri.startswith('data:'):
                    return match.group(0)
                absolute = urljoin(base_url, uri)
                endpoint = 'playlist.m3u8' if is_master else 'segment.ts'
                return (match.group(1) + prefix + endpoint + '?u='
                        + quote(absolute.encode('utf-8'), safe='')
                        + match.group(3))

            output.append(re.sub(r'(URI=")([^"]+)(")', replace_uri, line))
            continue

        absolute = urljoin(base_url, stripped)
        endpoint = 'playlist.m3u8' if is_master else 'segment.ts'
        output.append(prefix + endpoint + '?u='
                      + quote(absolute.encode('utf-8'), safe=''))

    return '\n'.join(output) + '\n'


def _playlist_segments(text, base_url):
    """URL assoluti dei segmenti di una playlist multimediale."""
    segments = []
    for line in (text or '').splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith('#'):
            continue
        segments.append(urljoin(base_url, stripped))
    return segments


def _cache_touch(url):
    try:
        segment = _SEGMENT_CACHE.pop(url)
    except KeyError:
        return
    _SEGMENT_CACHE[url] = segment


def _cache_segment(url, segment):
    with _SEGMENT_LOCK:
        _SEGMENT_CACHE[url] = segment
        while len(_SEGMENT_CACHE) > _SEGMENT_CACHE_MAX:
            victim = None
            for key in _SEGMENT_CACHE:
                if key != url:
                    victim = key
                    break
            if victim is None:
                break
            _SEGMENT_CACHE.pop(victim)


def _download_segment(url):
    started = time.time()
    response = _http_get(url, referer=_PROXY.get('referer') or None,
                         timeout=(5, 20))
    response.raise_for_status()
    raw = response.content
    elapsed = time.time() - started
    segment = pngsegment.decode_segment(raw)
    # Il diagnostico condiviso ricava la qualita' video dal TS decodificato e
    # misura la banda sui byte realmente scaricati (nessun traffico extra).
    bandwidth.learn_segment(segment)
    duration = _segment_duration(url)
    if duration > 0:
        bandwidth.sample(len(raw), elapsed, duration)
    _cache_segment(url, segment)
    return segment


def _get_segment(url):
    with _SEGMENT_LOCK:
        cached = _SEGMENT_CACHE.get(url)
        if cached is not None:
            _cache_touch(url)
            return cached
        event = _SEGMENT_EVENTS.get(url)
        if event is None:
            event = threading.Event()
            _SEGMENT_EVENTS[url] = event
            owner = True
        else:
            owner = False

    if not owner:
        # Un altro thread (proxy o precaricamento) sta gia' decodificando lo
        # stesso segmento: aspettiamo invece di scaricarlo due volte.
        event.wait(60)
        with _SEGMENT_LOCK:
            cached = _SEGMENT_CACHE.get(url)
            if cached is not None:
                _cache_touch(url)
                return cached
        return _download_segment(url)

    try:
        return _download_segment(url)
    finally:
        with _SEGMENT_LOCK:
            _SEGMENT_EVENTS.pop(url, None)
        event.set()


def _prefetch_worker():
    while True:
        with _PREFETCH_COND:
            while not _PREFETCH_QUEUE:
                _PREFETCH_COND.wait()
            url = _PREFETCH_QUEUE.popleft()
        try:
            _get_segment(url)
        except Exception:
            pass


def _start_prefetch_workers():
    """Avvia (una sola volta) i thread che preparano i segmenti in anticipo."""
    global _PREFETCH_THREADS

    alive = [thread for thread in _PREFETCH_THREADS if thread.is_alive()]
    _PREFETCH_THREADS = alive
    while len(alive) < _PREFETCH_WORKERS:
        thread = threading.Thread(target=_prefetch_worker)
        thread.daemon = True
        thread.start()
        alive.append(thread)
        _PREFETCH_THREADS = alive


def _prefetch_segments(segment_urls):
    """Accoda i segmenti mancanti nell'ordine in cui il player li chiedera'."""
    if not segment_urls:
        return

    with _SEGMENT_LOCK:
        pending = set(_PREFETCH_QUEUE)
        candidates = []
        for url in segment_urls:
            if not url or url in pending:
                continue
            if url in _SEGMENT_CACHE or url in _SEGMENT_EVENTS:
                continue
            candidates.append(url)
            pending.add(url)

    if not candidates:
        return

    _start_prefetch_workers()

    with _PREFETCH_COND:
        room = _PREFETCH_MAX - len(_PREFETCH_QUEUE)
        if room > 0:
            _PREFETCH_QUEUE.extend(candidates[:room])
        _PREFETCH_COND.notify_all()


class _ProxyServer(socketserver.ThreadingMixIn, http_server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def handle_error(self, request, client_address):
        # Connessioni chiuse dal player: non sono errori da loggare.
        if isinstance(sys.exc_info()[1], (socket.error, socket.timeout)):
            return
        socketserver.BaseServer.handle_error(self, request, client_address)


class _ProxyHandler(http_server.BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'
    timeout = 30
    # Il player legge da 127.0.0.1: senza Nagle la playlist arriva subito.
    disable_nagle_algorithm = True

    def do_GET(self):
        self._serve(True)

    def do_HEAD(self):
        self._serve(False)

    def _serve(self, with_body):
        parsed = urlparse(self.path)
        prefix = '/p/%s/' % _PROXY.get('sid', '')
        if not _PROXY.get('sid') or not parsed.path.startswith(prefix):
            self.send_error(404)
            return

        route = parsed.path[len(prefix):]
        params = parse_qs(parsed.query)
        upstream = params.get('u', [''])[0]

        try:
            if route == 'playlist.m3u8':
                if upstream:
                    response = _http_get(
                        upstream, referer=_PROXY.get('referer') or None,
                        timeout=(4, 10))
                    response.raise_for_status()
                    text = response.text or ''
                    used_url = response.url or upstream
                else:
                    text, used_url = _proxy_fetch_playlist()
                _remember_durations(text, used_url)
                data = _proxy_rewrite_playlist(text, used_url, prefix)
                data = data.encode('utf-8')
                content_type = 'application/vnd.apple.mpegurl'
                if '#EXT-X-STREAM-INF' not in text:
                    _prefetch_segments(_playlist_segments(text, used_url))

            elif route == 'segment.ts':
                if not upstream:
                    self.send_error(404)
                    return
                data = _get_segment(upstream)
                content_type = 'video/mp2t'

            else:
                self.send_error(404)
                return

        except Exception as exc:
            logger.error('streamcorner proxy %s: %s' % (route, exc))
            self.send_error(502)
            return

        self.send_response(200)
        self.send_header('Content-Type', content_type)
        self.send_header('Content-Length', str(len(data)))
        self.send_header('Cache-Control', 'no-cache, no-store, must-revalidate')
        self.end_headers()

        if with_body:
            try:
                self.wfile.write(data)
            except (socket.error, socket.timeout):
                pass

    def log_message(self, *args):
        pass


def _start_image_proxy(media_url, referer, origin):
    """Avvia il proxy locale e restituisce l'URL della playlist, o None."""
    global _SEGMENT_CACHE

    # Nuova riproduzione: il diagnostico di banda condiviso riparte da zero e
    # mostrera' il popup informativo del sorgente appena ha una misura reale.
    bandwidth.start_session('streamcorner', announce=True)

    with _PROXY_LOCK:
        _PROXY['media_url'] = media_url
        _PROXY['referer'] = referer or (origin + '/')
        _PROXY['sid'] = binascii.hexlify(os.urandom(8)).decode('ascii')

        with _PLAYLIST_LOCK:
            _PLAYLIST['text'] = ''
            _PLAYLIST['base'] = ''
            _PLAYLIST['fetched'] = 0.0

        with _DURATIONS_LOCK:
            _SEGMENT_DURATIONS.clear()

        with _SEGMENT_LOCK:
            _SEGMENT_CACHE = OrderedDict()

        with _PREFETCH_COND:
            while _PREFETCH_QUEUE:
                _PREFETCH_QUEUE.popleft()

        if _PROXY['server'] is None:
            server = _ProxyServer(('127.0.0.1', 0), _ProxyHandler)
            _PROXY['port'] = server.server_address[1]
            _PROXY['server'] = server
            thread = threading.Thread(target=server.serve_forever)
            thread.daemon = True
            thread.start()
            logger.info('streamcorner proxy avviato su 127.0.0.1:%d'
                        % _PROXY['port'])
            logger.info('streamcorner: decodifica PNG con %s'
                        % pngsegment.backend())

        port = _PROXY['port']
        sid = _PROXY['sid']

    # Valida subito la playlist e prepara i primi segmenti: se il CDN non
    # risponde meglio un avviso che un errore del player.
    try:
        text, base = _proxy_fetch_playlist(force=True)
    except Exception as exc:
        logger.error('streamcorner: proxy playlist %s: %s'
                     % (media_url[:80], exc))
        return None

    _start_prefetch_workers()
    _prefetch_segments(_playlist_segments(text, base))
    return 'http://127.0.0.1:%d/p/%s/playlist.m3u8' % (port, sid)


# ============================================================
# Menu
# ============================================================

@support.menu
def mainlist(item):
    top = [('Canali', ['', 'canali']),
           ('Eventi Live', ['', 'eventi']),
           ('In programma', ['', 'eventi_programmati'])]
    return locals()


def canali(item):
    logger.debug()
    data = _channel_list()
    if data is None:
        try:
            from platformcode import platformtools
            platformtools.dialog_notification(
                'StreamCorner', 'Servizio momentaneamente non disponibile')
        except Exception:
            pass
        return []

    itemlist = []
    seen = set()
    for entry in _entries(data):
        if _is_vip(entry):
            continue

        stream_id = _first(entry, _ID_KEYS, stringify=True)
        title = _first(entry, _NAME_KEYS)
        urls = _streams(entry)

        if not stream_id and not urls:
            continue
        if not title:
            home = _first(entry, ('home_team', 'homeTeam'))
            away = _first(entry, ('away_team', 'awayTeam'))
            if home or away:
                title = ('%s - %s' % (home, away)).strip(' -')
        if not title:
            title = 'Canale %s' % stream_id if stream_id else 'Canale'

        key = (title.lower(), stream_id)
        if key in seen:
            continue
        seen.add(key)

        new_item = item.clone(
            title=title,
            thumbnail=_first(entry, _LOGO_KEYS),
            plot=_first(entry, _PLOT_KEYS),
            action='sources' if stream_id else 'findvideos',
            url=stream_id or _play_url(urls[0]),
        )
        if urls:
            new_item.videourl = _play_url(urls[0])
        itemlist.append(new_item)

    itemlist.sort(key=lambda it: it.title.lower())
    return itemlist


def sources(item):
    logger.debug()
    data = _provider('channels', item.url)
    streams = _streams(data) if data is not None else []

    if not streams and getattr(item, 'videourl', ''):
        return findvideos(item)

    if not streams:
        # Nessuna sorgente in chiaro: avvisiamo invece di mostrare un menu vuoto.
        drm_streams = _streams(data, include_drm=True) if data is not None else []
        if drm_streams:
            try:
                from platformcode import platformtools
                platformtools.dialog_notification(
                    'StreamCorner', 'Sorgente disponibile solo in DRM')
            except Exception:
                pass
        return []

    if len(streams) == 1:
        item.videourl = _play_url(streams[0])
        return findvideos(item)

    itemlist = []
    for number, stream in enumerate(streams):
        title = stream['name'] or 'Server %d' % (number + 1)
        itemlist.append(item.clone(
            title=title,
            action='findvideos',
            url=_play_url(stream),
            videourl=_play_url(stream),
        ))
    return itemlist


# ============================================================
# Eventi live
# ============================================================

def _event_items(item, events, wanted, by_start=False):
    itemlist = []
    for event in events:
        # Ricalcola lo stato da start/end: la lista puo' arrivare dalla cache
        # su disco e uno stato salvato 10 minuti fa sarebbe ormai vecchio.
        status = _event_status(event)
        if status == 'unknown':
            status = event.get('status') or 'unknown'
        if status not in wanted:
            continue

        details = []
        if status == 'soon':
            details.append('In programma')
        elif status == 'live':
            details.append('In diretta')
        if event.get('league'):
            details.append(event['league'])
        if event.get('category'):
            details.append(liveevents.sport_label(event['category']))
        time_text = _event_time_text(event)
        if time_text:
            details.append(time_text)
        details.append('%d sorgenti' % len(event['sources']))

        sources = event.get('sources') or []
        first = sources[0] if sources else {}
        url = ('%s|%s' % (first.get('provider') or 'extra',
                          first.get('stream_id'))) if first.get('stream_id') else ''

        new_item = item.clone(
            title=event['name'] or 'Evento',
            thumbnail=event.get('poster') or '',
            plot=u' \u00b7 '.join(details),
            action='event_sources',
            url=url,
        )
        new_item.live_event = event
        itemlist.append(new_item)

    if by_start:
        itemlist.sort(key=lambda it: (
            getattr(it, 'live_event', {}).get('start_time') or 0,
            it.title.lower()))
    else:
        itemlist.sort(key=lambda it: (
            (getattr(it, 'live_event', {}).get('league') or '').lower(),
            it.title.lower()))
    return itemlist


def eventi(item):
    """Solo gli eventi sportivi in corso in questo momento."""
    logger.debug()
    events = _home_events()
    if events is None:
        _notify('Servizio momentaneamente non disponibile')
        return []

    itemlist = _event_items(item, events, ('live',))
    if not itemlist:
        _notify('Nessun evento in diretta adesso')
    return itemlist


def eventi_programmati(item):
    """Eventi non ancora iniziati, ordinati per orario di inizio."""
    logger.debug()
    events = _home_events()
    if events is None:
        _notify('Servizio momentaneamente non disponibile')
        return []

    itemlist = _event_items(item, events, ('soon',), by_start=True)
    if not itemlist:
        _notify('Nessun evento in programma')
    return itemlist


def _detail_streams(detail):
    """Sorgenti riproducibili di un dettaglio evento, per qualsiasi provider.

    I provider Home espongono 'streams'; NBA usa 'live' (e 'vods', che qui
    non ci interessano perche' sono partite passate).
    """
    if not isinstance(detail, dict):
        return []
    streams = detail.get('streams')
    if not isinstance(streams, list) or not streams:
        streams = detail.get('live')
    if not isinstance(streams, list):
        return []
    return [stream for stream in streams if isinstance(stream, dict)]


_GENERIC_SOURCE_RE = re.compile(
    r'^(?:stream|server|source|sorgente|canale|channel)\s*#?\s*\d*'
    r'(?:\s*(?:hd|sd|fhd|uhd))?$', re.I)

# Nome leggibile del player, per non mostrare solo il dominio grezzo.
_EMBED_BRANDS = (
    ('aurasportsplayer', 'AuraSports'),
    ('streamxhd1', 'StreamXHD'),
    ('embedme', 'EmbedMe'),
    ('104game', '104Game'),
    ('streamec', 'StreamEC'),
    ('xstream', 'XStream'),
    ('candyshop', 'CandyShop'),
    ('edgestream', 'EdgeStream'),
)

# Sigle canale note, cosi' "espn" diventa "ESPN" e "espn2" "ESPN 2".
_CHANNEL_ALIASES = {
    'espn': 'ESPN',
    'espn2': 'ESPN 2',
    'espn3': 'ESPN 3',
    'espn4': 'ESPN 4',
    'telemundo': 'Telemundo',
    'dsports': 'DSports',
    'dazn': 'DAZN',
    'fox': 'Fox',
    'foxsports': 'Fox Sports',
    'tnt': 'TNT',
    'tntsports': 'TNT Sports',
}


def _embed_brand(url):
    """Nome leggibile dell'host del player (AuraSports, StreamXHD, ...)."""
    low = (url or '').lower()
    for key, name in _EMBED_BRANDS:
        if key in low:
            return name
    origin = _origin(url).replace('https://', '').replace('http://', '')
    return origin


def _embed_channel(url):
    """Codice canale ricavabile dall'URL, solo quando e' affidabile.

    Esempi: /event/espn-401875029 -> ESPN, ?stream=disney15 -> disney15.
    Per gli altri host si restituisce stringa vuota: meglio niente che un
    identificativo interno senza significato.
    """
    parts = urlparse(url or '')
    host = parts.netloc.lower()

    if 'streamxhd1' in host:
        values = parse_qs(parts.query).get('stream')
        if values and values[0].strip():
            code = values[0].strip()
            return _CHANNEL_ALIASES.get(code.lower(), code)

    if 'aurasportsplayer' in host:
        match = re.search(r'/event/([^/?#]+)', parts.path, re.I)
        if match:
            slug = match.group(1)
            prefix = slug.split('-', 1)[0].lower()
            if prefix:
                return _CHANNEL_ALIASES.get(
                    prefix, prefix.upper() if prefix.isalpha() else '')

    return ''


def _source_title(stream):
    """Titolo leggibile di una sorgente evento.

    Usa il source_name del provider quando e' parlante; se e' solo
    "STREAM 1" aggiunge il brand del player e, quando ricavabile, la sigla
    del canale. Nessuna richiesta di rete: solo dati gia' presenti.
    """
    embed = (stream.get('embed_url') or '').strip()
    raw = (stream.get('source_name') or '').strip()
    generic = not raw or bool(_GENERIC_SOURCE_RE.match(raw))
    title = raw or 'Server'

    brand = _embed_brand(embed)
    if brand and brand.lower() not in title.lower():
        title = u'%s \u00b7 %s' % (title, brand)

    if generic:
        channel = _embed_channel(embed)
        if channel and channel.lower() not in title.lower():
            title = u'%s (%s)' % (title, channel)

    return title


def _event_source_items(item, event):
    """Voci riproducibili ricavate dalle sorgenti gia' note dell'evento."""
    itemlist = []
    seen = set()
    for source in event.get('sources') or []:
        stream_id = source.get('stream_id')
        if not stream_id:
            continue
        provider = source.get('provider') or 'extra'
        detail = _event_detail(stream_id, provider)
        if not isinstance(detail, dict):
            # Un provider puo' essere momentaneamente giu': non deve bloccare
            # le sorgenti degli altri provider.
            _FAIL_CACHE['ts'] = 0
            continue
        for stream in _detail_streams(detail):
            if not _source_supported(stream):
                continue
            embed = (stream.get('embed_url') or '').strip()
            if not embed or embed in seen:
                continue
            seen.add(embed)

            name = _source_title(stream)

            new_item = item.clone(
                title=name,
                thumbnail=event.get('poster') or '',
                plot=event.get('name') or '',
                action='event_play',
                url=embed,
                videourl=embed,
            )
            new_item.live_event = event
            itemlist.append(new_item)
    return itemlist


def event_sources(item):
    logger.debug()
    event = getattr(item, 'live_event', None)
    if not event:
        # Item ricreato da preferiti o da un link diretto: una sola sorgente.
        stream_id = item.url or ''
        provider = getattr(item, 'live_provider', '') or ''
        if '|' in stream_id:
            provider, stream_id = stream_id.split('|', 1)
        provider = provider or 'extra'
        detail = _event_detail(stream_id, provider) if stream_id else None
        if not detail and provider != 'extra':
            detail = _event_detail(stream_id, 'extra')
            provider = 'extra'
        if not detail:
            _notify('Evento non disponibile')
            return []
        event = {
            'name': detail.get('event_name') or item.title,
            'poster': detail.get('poster') or '',
            'sources': [
                {'provider': provider, 'stream_id': stream_id, 'name': ''}],
        }

    itemlist = _event_source_items(item, event)
    if not itemlist:
        # Le sorgenti Home non hanno prodotto nulla: solo ora paghiamo la
        # lista Extra (pesante) come fallback.
        if _merge_extra_sources([event]):
            itemlist = _event_source_items(item, event)

    if not itemlist:
        _notify('Nessuna sorgente disponibile')
        return []
    if len(itemlist) == 1:
        return event_play(itemlist[0])
    return itemlist


def event_play(item):
    logger.debug()
    embed = getattr(item, 'videourl', '') or item.url
    if not embed:
        return []

    resolved = _resolve_embed(embed)
    if not resolved:
        _notify('Sorgente non supportata')
        return []

    media, referer, origin = resolved
    clean = media.split('?')[0].lower()
    if clean.endswith('.mpd'):
        # Gli eventi non espongono chiavi ClearKey: un manifest DASH qui e'
        # quasi sempre Widevine/PlayReady, quindi non riproducibile.
        _notify('Sorgente disponibile solo in DRM')
        return []

    if _is_png_playlist(media, referer):
        # Segmenti PNG/WebP: il player non li capisce, li serve il proxy
        # locale che li decodifica in MPEG-TS.
        local_url = _start_image_proxy(media, referer, origin)
        if not local_url:
            _notify('Sorgente non raggiungibile')
            return []
        headers = {
            'User-Agent': UA,
            'Referer': referer or origin + '/',
            'Origin': origin,
        }
        play_item = item.clone(
            url=local_url,
            action='play',
            server='directo',
            manifest='hls',
            extra_headers=headers,
            referer=referer or origin + '/',
            origin=origin,
            resolved=True,
            live=True,
        )
        return support.server(play_item, itemlist=[play_item],
                              Download=False, Videolibrary=False,
                              CheckLinks=False)

    if not _media_ok(media, referer):
        _notify('Sorgente non raggiungibile')
        return []

    headers = {
        'User-Agent': UA,
        'Referer': referer or origin + '/',
        'Origin': origin,
    }
    play_item = item.clone(
        url=media,
        action='play',
        server='directo',
        extra_headers=headers,
        referer=referer or origin + '/',
        origin=origin,
        resolved=True,
        live=True,
    )
    if clean.endswith('.m3u8'):
        play_item.manifest = 'hls'

    return support.server(play_item, itemlist=[play_item],
                          Download=False, Videolibrary=False)


# ============================================================
# Play
# ============================================================

def findvideos(item):
    logger.debug()
    url = getattr(item, 'videourl', '') or item.url
    if not url:
        return []

    keys = ''
    token = _embed_token(url)
    if token:
        config = _decode_token(token)
        if config is None:
            try:
                from platformcode import platformtools
                platformtools.dialog_notification(
                    'StreamCorner', 'Sorgente non decodificabile')
            except Exception:
                pass
            return []
        url = (config.get('stream_url') or '').strip()
        keys = (config.get('keys') or '').strip()
    if not url:
        return []

    referer = getattr(item, 'referer', '') or (host + '/')
    origin = getattr(item, 'origin', '') or host
    headers = {
        'User-Agent': UA,
        'Referer': referer,
        'Origin': origin,
    }

    clean = url.split('?')[0].lower()
    play_item = None
    if clean.endswith('.m3u8'):
        play_item = item.clone(
            url=url,
            action='play',
            server='directo',
            manifest='hls',
            extra_headers=headers,
            referer=referer,
            origin=origin,
            resolved=True,
        )
    elif clean.endswith('.mpd'):
        # DASH ClearKey: la chiave kid:key arriva gia' pronta dal token.
        if keys and _ALLOW_CLEARKEY:
            play_item = item.clone(
                url=url,
                action='play',
                server='directo',
                manifest='mpd',
                drm=_CLEARKEY_DRM,
                license=keys,
                extra_headers=headers,
                referer=referer,
                origin=origin,
                resolved=True,
            )
        else:
            # Manifest DASH protetto senza chiavi (Widevine/PlayReady):
            # non e' riproducibile e non ha senso passarlo ai resolver.
            try:
                from platformcode import platformtools
                platformtools.dialog_notification(
                    'StreamCorner', 'Sorgente disponibile solo in DRM')
            except Exception:
                pass
            return []
    elif clean.endswith('.mp4') or clean.endswith('.ts'):
        play_item = item.clone(
            url=url,
            action='play',
            server='directo',
            extra_headers=headers,
            referer=referer,
            origin=origin,
            resolved=True,
        )

    if play_item is None:
        # Formato non gestito (o DRM non abilitato): lo proviamo comunque con
        # i resolver dell'addon, senza bloccare l'utente.
        play_item = item.clone(
            url=url,
            action='play',
            server='',
            extra_headers=headers,
            referer=referer,
            origin=origin,
        )

    return support.server(play_item, itemlist=[play_item],
                          Download=False, Videolibrary=False)
