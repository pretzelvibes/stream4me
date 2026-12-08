# -*- coding: utf-8 -*-
# ------------------------------------------------------------
# Canale per DaddyLive - canali 24/7
# ------------------------------------------------------------
#
# Fase 1: solo i canali 24/7 di https://thedaddy.li/24-7-channels.php.
# Gli eventi live non sono ancora gestiti.
#
# La pagina /hub/stream-<id>.php contiene un iframe verso xstream.st che
# espone direttamente 5 playlist HLS candyshop senza passare dal widget
# Turnstile di dembed. I segmenti candyshop sono normali MPEG-TS (a volte
# con estensione .js) e non richiedono Referer.
#
# Il proxy locale serve playlist e segmenti: candyshop rifiuta con 403
# qualunque richiesta che contenga un header Referer, e il player ne invia
# sempre uno. Il proxy lo rimuove e restituisce i byte MPEG-TS così come sono.
# I segmenti non vengono decodificati: è un semplice passaggio.

import http.server as http_server
import json
import os
import re
import socket
import socketserver
import sys
import threading
import time
from html import unescape as html_unescape
from urllib.parse import parse_qs, quote, urljoin, urlparse

from core import support
from platformcode import logger, platformtools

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


host = support.config.get_channel_url().rstrip('/')
LIST_URL = host + '/24-7-channels.php'
XSTREAM_URL = 'https://xstream.st/dady.php?stream=DADY%s'
BROWSER_UA = (
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64) '
    'AppleWebKit/537.36 (KHTML, like Gecko) '
    'Chrome/120.0.0.0 Safari/537.36'
)

_LIST_TTL = 3 * 3600
_LIST_LOCK = threading.Lock()
_LIST_CACHE = {'time': 0.0, 'channels': [], 'letters': []}

_CARD_RE = re.compile(r'<a\s+class="card"(.*?)</a>', re.S | re.I)
_ID_RE = re.compile(r'href="[^"]*?/watch\.php\?id=(\d+)"', re.I)
_TITLE_RE = re.compile(r'class="card__title"[^>]*>(.*?)</div>', re.S | re.I)
_ATTR_TITLE_RE = re.compile(r'data-title="([^"]*)"', re.I)
_FIRST_RE = re.compile(r'data-first="([^"]*)"', re.I)
_TAG_RE = re.compile(r'<[^>]+>')

_GROUP_LABELS = {'#': '#', '0-9': '0-9', '?': 'Altri'}

# Canali italiani: il sito etichetta quasi tutti con "Italy"/"Italia", ma
# riconosciamo anche i nomi dei broadcaster italiani inequivocabili, così la
# cartella continua a funzionare se in futuro cambiano il suffisso.
_ITALIAN_RE = re.compile(
    r'\b(?:italy|italia|italian)\b'
    r'|\brai\b'
    r'|\bmediaset\b'
    r'|\bla7'
    r'|\bsportitalia\b'
    r'|\btv\s*2000\b'
    r'|\b7\s*gold\b'
    r'|\bdazn\s+zona\b',
    re.I
)


# ============================================================
# HTTP
# ============================================================

_LOCAL = threading.local()


def _session():
    session = getattr(_LOCAL, 'session', None)
    if session is None and requests is not None:
        session = requests.Session()
        # Alcuni CDN usano certificati non validi su dispositivi vecchi.
        session.verify = False
        session.headers.update({
            'User-Agent': BROWSER_UA,
            'Accept-Language': 'en-US,en;q=0.9'
        })
        _LOCAL.session = session
    return session


def _reset_session():
    try:
        delattr(_LOCAL, 'session')
    except Exception:
        pass


def _http_get(url, headers=None, timeout=(6, 20), retries=1):
    if requests is None:
        raise RuntimeError('modulo requests non disponibile')

    last_error = None
    for _attempt in range(retries + 1):
        session = _session()
        if session is None:
            raise RuntimeError('modulo requests non disponibile')
        try:
            return session.get(url, headers=headers or {}, timeout=timeout)
        except Exception as exc:
            last_error = exc
            # Una connessione keep-alive può essere stata chiusa dal server:
            # la ricreiamo e riproviamo una volta.
            _reset_session()

    raise last_error


# ============================================================
# Elenco canali 24/7
# ============================================================

def _clean_text(value):
    value = html_unescape(value or '')
    value = _TAG_RE.sub(' ', value)
    return re.sub(r'\s+', ' ', value).strip()


def _is_italian(title, attr_title=''):
    return bool(_ITALIAN_RE.search('%s %s' % (title or '', attr_title or '')))


def _group_for(letter):
    letter = (letter or '').strip()
    if not letter:
        return '?'
    first = letter[0]
    if first == '#':
        return '#'
    if first.isdigit():
        return '0-9'
    if first.isalpha():
        return first.upper()
    return '?'


def _group_order(group):
    if group == '#':
        return (0, '')
    if group == '0-9':
        return (1, '')
    if group == '?':
        return (3, '')
    return (2, group)


def _group_label(group):
    return _GROUP_LABELS.get(group, group)


def _parse_channels(html):
    channels = []
    seen = set()
    counts = {}

    for attrs in _CARD_RE.findall(html or ''):
        match_id = _ID_RE.search(attrs)
        if not match_id:
            continue
        channel_id = match_id.group(1)
        if channel_id in seen:
            continue
        seen.add(channel_id)

        match_title = _TITLE_RE.search(attrs)
        title = _clean_text(match_title.group(1) if match_title else '')
        match_attr_title = _ATTR_TITLE_RE.search(attrs)
        attr_title = _clean_text(match_attr_title.group(1)
                                if match_attr_title else '')
        if not title:
            title = attr_title
        if not title:
            title = 'Canale %s' % channel_id

        match_first = _FIRST_RE.search(attrs)
        letter = (match_first.group(1) if match_first else title[:1]).strip()
        group = _group_for(letter)

        channels.append({
            'id': channel_id,
            'title': title,
            'attr_title': attr_title,
            'letter': letter,
            'group': group,
            'italian': _is_italian(title, attr_title),
            'search': ('%s %s' % (title, attr_title)).lower()
        })
        counts[group] = counts.get(group, 0) + 1

    if not channels:
        raise IOError('elenco canali non trovato nella pagina')

    channels.sort(key=lambda channel: (channel['title'].lower(),
                                       channel['id']))
    letters = sorted(counts.items(), key=lambda item: _group_order(item[0]))
    return channels, letters


def _fetch_channels(force=False):
    now = time.time()
    with _LIST_LOCK:
        cached = _LIST_CACHE['channels']
        if (not force and cached
                and now - _LIST_CACHE['time'] < _LIST_TTL):
            return cached, _LIST_CACHE['letters']

        try:
            response = _http_get(LIST_URL, timeout=(6, 20))
            response.raise_for_status()
            channels, letters = _parse_channels(response.text)
        except Exception as exc:
            if cached:
                logger.info('daddylive: elenco non aggiornato, uso la cache (%s)'
                            % exc)
                return cached, _LIST_CACHE['letters']
            raise

        _LIST_CACHE['time'] = now
        _LIST_CACHE['channels'] = channels
        _LIST_CACHE['letters'] = letters
        logger.info('daddylive: %d canali 24/7 caricati' % len(channels))
        return channels, letters


def _channel_item(item, channel):
    title = channel.get('title') or ('Canale %s' % channel.get('id'))
    return item.clone(
        title=title,
        fulltitle=title,
        plot='Canale 24/7 DaddyLive\nID: %s' % channel.get('id'),
        item_id=channel.get('id') or '',
        action='findvideos',
        kind='channel'
    )


# ============================================================
# Menu
# ============================================================

@support.menu
def mainlist(item):
    top = [
        ('Canali Italiani 24/7', ['', 'italian']),
        ('Tutti i canali 24/7 (A-Z)', ['', 'letters'])
    ]
    search = ''
    return locals()


def italian(item):
    logger.debug()
    try:
        all_channels, _groups = _fetch_channels()
    except Exception as exc:
        logger.error('daddylive: elenco canali non disponibile (%s)' % exc)
        platformtools.dialog_ok('DaddyLive',
                                'Elenco canali non disponibile. Riprova più tardi.')
        return []

    selected = [channel for channel in all_channels if channel.get('italian')]
    if not selected:
        platformtools.dialog_ok('DaddyLive',
                                'Nessun canale italiano disponibile al momento.')
        return []
    return [_channel_item(item, channel) for channel in selected]


def letters(item):
    logger.debug()
    try:
        _channels, groups = _fetch_channels()
    except Exception as exc:
        logger.error('daddylive: elenco canali non disponibile (%s)' % exc)
        platformtools.dialog_ok('DaddyLive',
                                'Elenco canali non disponibile. Riprova più tardi.')
        return []

    itemlist = []
    for group, count in groups:
        label = _group_label(group)
        itemlist.append(item.clone(
            title='%s (%d)' % (label, count),
            fulltitle='%s (%d)' % (label, count),
            plot='%d canali' % count,
            item_id=group,
            action='channels',
            kind='group'
        ))
    return itemlist


def channels(item):
    logger.debug()
    group = item.__dict__.get('item_id') or ''
    try:
        all_channels, _groups = _fetch_channels()
    except Exception as exc:
        logger.error('daddylive: elenco canali non disponibile (%s)' % exc)
        platformtools.dialog_ok('DaddyLive',
                                'Elenco canali non disponibile. Riprova più tardi.')
        return []

    if group:
        selected = [c for c in all_channels if c.get('group') == group]
    else:
        selected = all_channels
    return [_channel_item(item, channel) for channel in selected]


def search(item, text):
    logger.debug()
    query = (text or '').strip().lower()
    if not query:
        return []

    try:
        all_channels, _groups = _fetch_channels()
    except Exception as exc:
        logger.error('daddylive: ricerca non disponibile (%s)' % exc)
        return []

    words = [word for word in re.split(r'\s+', query) if word]
    selected = [
        channel for channel in all_channels
        if all(word in channel.get('search', '') for word in words)
    ]
    return [_channel_item(item, channel) for channel in selected]


# ============================================================
# Risoluzione stream: xstream.st -> playlist candyshop
# ============================================================

def _xstream_urls(channel_id):
    url = XSTREAM_URL % str(channel_id)
    headers = {'Referer': '%s/hub/stream-%s.php' % (host, channel_id)}
    response = _http_get(url, headers=headers, timeout=(6, 20), retries=1)
    response.raise_for_status()

    match = re.search(r'const\s+streamUrls\s*=\s*\[(.*?)\];',
                      response.text, re.S)
    if not match:
        raise IOError('streamUrls non trovato')

    block = match.group(1)
    urls = []
    try:
        values = json.loads('[' + block + ']')
    except Exception:
        values = []
    for value in values:
        if isinstance(value, str) and value.startswith('http'):
            urls.append(value)

    if not urls:
        for value in re.findall(r'"(https?://[^"]+)"', block):
            urls.append(value.replace('\\u0026', '&').replace('\\/', '/'))

    return urls


def _fetch_playlist(url, timeout=(5, 12)):
    response = _http_get(url, timeout=timeout, retries=0)
    if response.status_code in (403, 404, 410):
        raise IOError('playlist HTTP %s' % response.status_code)
    response.raise_for_status()

    text = response.text or ''
    if '#EXTM3U' not in text[:1000]:
        raise IOError('playlist non valida')
    return text, (response.url or url)


def _resolve_channel(channel_id):
    urls = _xstream_urls(channel_id)
    if not urls:
        raise IOError('nessun host restituito da xstream')

    deadline = time.time() + 18.0
    last_error = None
    for url in urls:
        remaining = deadline - time.time()
        if remaining <= 0:
            break
        try:
            text, used_url = _fetch_playlist(url)
            return used_url, text, url
        except Exception as exc:
            last_error = exc
            domain = urlparse(url).netloc
            logger.info('daddylive: host %s non disponibile (%s)'
                        % (domain, exc))

    raise IOError('nessun host disponibile (%s)' % last_error)


def _get_segment(url):
    """Scarica un segmento dal CDN senza inoltrare il Referer del player.

    I segmenti candyshop sono MPEG-TS normali (a volte con estensione .js):
    non vanno decodificati, si restituiscono al player così come sono.
    """
    response = _http_get(url, timeout=(5, 20), retries=1)
    if response.status_code in (403, 404, 410):
        raise IOError('segmento HTTP %s' % response.status_code)
    response.raise_for_status()

    # I segmenti candyshop hanno estensione .js ma sono MPEG-TS: alcuni nodi
    # del CDN li etichettano come javascript/testo e il player li scarterebbe.
    content_type = str(response.headers.get('Content-Type') or '').lower()
    if (not content_type or 'javascript' in content_type
            or 'text/html' in content_type):
        content_type = 'video/mp2t'
    return response.content, content_type


# ============================================================
# Proxy HTTP locale (playlist e segmenti)
# ============================================================

_PROXY_LOCK = threading.Lock()
_PROXY = {
    'server': None,
    'port': 0,
    'sid': '',
    'channel_id': '',
    'media_url': '',
    'text': '',
    'base_url': '',
    'fetched_at': 0.0,
    'refresh_lock': threading.RLock()
}


def _random_sid():
    return os.urandom(8).hex()


def _absolute_uri_attrs(line, base_url, prefix):
    """Riscrive gli URI dentro gli attributi delle direttive HLS.

    Tutto passa dal proxy locale: anche le chiavi e le mappe non devono
    ricevere il Referer del player.
    """
    def replace_uri(match):
        uri = match.group(2)
        if not uri or uri.startswith('data:'):
            return match.group(0)
        absolute = urljoin(base_url, uri)
        if absolute.lower().split('?')[0].endswith('.m3u8'):
            endpoint = 'variant.m3u8'
        else:
            endpoint = 'resource'
        target = (prefix + endpoint + '?u='
                  + quote(absolute.encode('utf-8'), safe=''))
        return match.group(1) + target + match.group(3)

    return re.sub(r'(URI=")([^"]+)(")', replace_uri, line)


def _rewrite_playlist(text, base_url, prefix):
    """Converte una playlist HLS in una versione servibile al player.

    Playlist, variant, segmenti e risorse passano dal proxy locale, che
    elimina il Referer prima di contattare il CDN.
    """
    is_master = ('#EXT-X-STREAM-INF' in text or '#EXT-X-MEDIA:' in text
                 or '#EXT-X-I-FRAME-STREAM-INF' in text)
    output = []

    for line in text.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        if stripped.startswith('#'):
            output.append(_absolute_uri_attrs(stripped, base_url, prefix))
            continue

        absolute = urljoin(base_url, stripped)
        endpoint = 'variant.m3u8' if is_master else 'segment.ts'
        output.append(prefix + endpoint + '?u='
                      + quote(absolute.encode('utf-8'), safe=''))

    return '\n'.join(output) + '\n'


def _live_playlist():
    """Playlist corrente, con rinnovo trasparente del token."""
    with _PROXY['refresh_lock']:
        now = time.time()
        if _PROXY['text'] and now - _PROXY['fetched_at'] < 2.0:
            return _PROXY['text'], _PROXY['base_url']

        media_url = _PROXY['media_url']
        try:
            text, base_url = _fetch_playlist(media_url, timeout=(5, 10))
        except Exception as exc:
            logger.info('daddylive: playlist scaduta, rinnovo (%s)' % exc)
            channel_id = _PROXY['channel_id']
            if not channel_id:
                raise
            media_url, text, _source = _resolve_channel(channel_id)
            base_url = media_url
            _PROXY['media_url'] = media_url
            logger.info('daddylive: URL stream aggiornato')

        _PROXY['text'] = text
        _PROXY['base_url'] = base_url
        _PROXY['fetched_at'] = time.time()
        return text, base_url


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
    timeout = 20
    disable_nagle_algorithm = True

    def do_GET(self):
        self._serve(True)

    def do_HEAD(self):
        self._serve(False)

    def _serve(self, with_body):
        parsed = urlparse(self.path)
        sid = _PROXY.get('sid') or ''
        prefix = '/p/%s/' % sid
        if not sid or not parsed.path.startswith(prefix):
            self.send_error(404)
            return

        route = parsed.path[len(prefix):]
        params = parse_qs(parsed.query)
        upstream = params.get('u', [''])[0]

        try:
            if route == 'playlist.m3u8':
                if upstream:
                    text, base_url = _fetch_playlist(upstream)
                else:
                    text, base_url = _live_playlist()
                data = _rewrite_playlist(text, base_url, prefix).encode('utf-8')
                content_type = 'application/vnd.apple.mpegurl'

            elif route == 'variant.m3u8':
                if not upstream:
                    self.send_error(404)
                    return
                try:
                    text, base_url = _fetch_playlist(upstream)
                except Exception:
                    # Il token del variant è scaduto: si riparte dalla
                    # playlist principale, che viene risolta di nuovo.
                    text, base_url = _live_playlist()
                data = _rewrite_playlist(text, base_url, prefix).encode('utf-8')
                content_type = 'application/vnd.apple.mpegurl'

            elif route == 'segment.ts':
                if not upstream:
                    self.send_error(404)
                    return
                data, content_type = _get_segment(upstream)

            elif route == 'resource':
                if not upstream:
                    self.send_error(404)
                    return
                response = _http_get(upstream, timeout=(5, 15), retries=0)
                response.raise_for_status()
                data = response.content
                content_type = str(
                    response.headers.get('Content-Type')
                    or 'application/octet-stream'
                )

            else:
                self.send_error(404)
                return

        except Exception as exc:
            # Un segmento che esce dalla finestra live è normale: non è un
            # guasto del canale, quindi non lo segnaliamo come errore.
            if route == 'segment.ts':
                logger.info('daddylive proxy %s: %s' % (route, exc))
            else:
                logger.error('daddylive proxy %s: %s' % (route, exc))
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


def _start_proxy(channel_id, media_url, text):
    with _PROXY['refresh_lock']:
        _PROXY['channel_id'] = str(channel_id)
        _PROXY['media_url'] = media_url
        _PROXY['text'] = text or ''
        _PROXY['base_url'] = media_url
        _PROXY['fetched_at'] = time.time()
        _PROXY['sid'] = _random_sid()

    if _PROXY['server'] is None:
        with _PROXY_LOCK:
            if _PROXY['server'] is None:
                server = _ProxyServer(('127.0.0.1', 0), _ProxyHandler)
                _PROXY['port'] = server.server_address[1]
                _PROXY['server'] = server
                thread = threading.Thread(target=server.serve_forever)
                thread.daemon = True
                thread.start()
                logger.info('daddylive proxy avviato su 127.0.0.1:%d'
                            % _PROXY['port'])

    return _PROXY['port'], _PROXY['sid']


# ============================================================
# Play
# ============================================================

def findvideos(item):
    logger.debug()

    channel_id = str(item.__dict__.get('item_id')
                     or getattr(item, 'url', '') or '').strip()
    if not re.match(r'^\d+$', channel_id):
        logger.error('daddylive: id canale non valido (%s)' % channel_id)
        return []

    try:
        media_url, text, _source = _resolve_channel(channel_id)
    except Exception as exc:
        logger.error('daddylive: canale %s non disponibile (%s)'
                     % (channel_id, exc))
        platformtools.dialog_ok('DaddyLive',
                                'Canale non disponibile in questo momento.')
        return []

    port, sid = _start_proxy(channel_id, media_url, text)
    local_url = 'http://127.0.0.1:%d/p/%s/playlist.m3u8' % (port, sid)
    logger.info('daddylive: riproduzione canale %s da %s'
                % (channel_id, local_url))

    play_item = item.clone(
        server='directo',
        url=local_url,
        manifest='hls',
        action='play',
        referer='%s/hub/stream-%s.php' % (host, channel_id),
        title=item.title
    )

    return support.server(
        play_item, itemlist=[play_item],
        Download=False, Videolibrary=False, CheckLinks=False
    )
