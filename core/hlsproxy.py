# -*- coding: utf-8 -*-
# ------------------------------------------------------------
# Proxy HTTP locale per flussi HLS
# ------------------------------------------------------------
#
# I provider HLS spesso accettano playlist e segmenti solo con certi header
# (o, al contrario, rifiutano il Referer che il player aggiunge sempre). Questo
# modulo espone un piccolo server su 127.0.0.1 che riscrive la playlist e
# inoltra playlist, segmenti e risorse secondarie (chiavi, init, mappe).
#
# Il canale fornisce un backend con tre metodi:
#
#   name                                      nome usato nei log
#   playlist(upstream) -> (testo, url_base)   upstream '' = playlist live
#   segment(url) -> bytes                     tipicamente decodifica PNG
#   resource(url) -> (bytes, content_type)    chiavi, init, mappe...
#
# Il server HTTP è uno solo per istanza: start() assegna un nuovo sid e
# restituisce (porta, sid). L'URL da passare al player è
#
#   http://127.0.0.1:<porta>/p/<sid>/playlist.m3u8
#
# SegmentCache raccoglie la parte comune di cache e precaricamento: i canali
# devono solo fornire come scaricare un segmento e come decodificarlo.

import http.server as http_server
import os
import re
import socket
import socketserver
import sys
import threading
from collections import OrderedDict, deque
from urllib.parse import parse_qs, quote, urljoin, urlparse

from platformcode import logger

# Backend attivi, indicizzati per sid. Il player chiede solo il sid nel path:
# così lo stesso handler serve più canali senza stato globale condiviso.
_BACKENDS = {}
_BACKENDS_LOCK = threading.Lock()
_BACKENDS_MAX = 8


def rewrite_playlist(text, base_url, prefix, audio=False):
    """Riscrive una playlist HLS perché passi dal proxy locale.

    Gli URI nelle direttive (chiavi, mappe, media) restano distinti dai
    segmenti: i primi vengono serviti come "resource", i secondi decodificati.
    Con audio=True i segmenti sono sempre indicati come .aac: è l'estensione
    che fa scegliere a inputstream.adaptive il reader ADTS per una rendition
    audio separata.
    """
    text = re.sub(r'RESOLUTION=\d+(?!x),', '', text)
    is_master = ('#EXT-X-STREAM-INF' in text or '#EXT-X-MEDIA:' in text
                 or '#EXT-X-I-FRAME-STREAM-INF' in text)
    output = []

    for line in text.splitlines():
        stripped = line.strip()
        if not stripped:
            continue

        if stripped.startswith('#'):
            def replace_uri(match):
                uri = match.group(2)
                if not uri or uri.startswith('data:'):
                    return match.group(0)
                absolute = urljoin(base_url, uri)
                is_playlist = is_master and (
                    stripped.startswith('#EXT-X-MEDIA')
                    or stripped.startswith('#EXT-X-I-FRAME-STREAM-INF')
                    or uri.lower().split('?')[0].endswith('.m3u8')
                )
                endpoint = 'variant.m3u8' if is_playlist else 'resource'
                return (
                    match.group(1) + prefix + endpoint + '?u='
                    + quote(absolute.encode('utf-8'), safe='') + match.group(3)
                )

            output.append(re.sub(r'(URI=")([^"]+)(")', replace_uri, stripped))
        else:
            absolute = urljoin(base_url, stripped)
            if is_master:
                endpoint = 'variant.m3u8'
            elif audio or absolute.split('?')[0].lower().endswith('.aac'):
                # Rendition audio separata (ADTS): il player sceglie il
                # reader ADTS solo se l'estensione dell'URL è .aac.
                endpoint = 'segment.aac'
            else:
                endpoint = 'segment.ts'
            output.append(
                prefix + endpoint + '?u='
                + quote(absolute.encode('utf-8'), safe='')
            )

    return '\n'.join(output) + '\n'


class SegmentCache(object):
    """Cache dei segmenti decodificati, con download in anticipo.

    La cache non deve mai sfrattare un segmento ancora in playlist: il player
    legge con qualche secondo di ritardo e potrebbe chiederlo ancora. Il
    chiamante può indicare quali URL sono "in finestra" tramite in_window.
    """

    def __init__(self, download=None, decode=None, max_size=8,
                 prefetch_workers=2, prefetch_max=6, in_window=None,
                 name='hlsproxy'):
        self.name = name
        self.download = download
        self.decode = decode or (lambda data: data)
        self.max_size = max_size
        self.prefetch_workers = prefetch_workers
        self.prefetch_max = prefetch_max
        self.in_window = in_window or (lambda url: False)

        self.lock = threading.Lock()
        self.segments = OrderedDict()
        self.events = {}
        self.cond = threading.Condition()
        self.queue = deque()
        self.threads = []

    def clear(self):
        with self.lock:
            self.segments.clear()
            self.events.clear()
        with self.cond:
            self.queue.clear()

    def _touch(self, url):
        """Segna un segmento come usato di recente (lock già acquisito)."""
        try:
            segment = self.segments.pop(url)
        except KeyError:
            return
        self.segments[url] = segment

    def _store(self, url, segment):
        with self.lock:
            self.segments[url] = segment
            while len(self.segments) > self.max_size:
                victim = None
                for key in self.segments:
                    if not self.in_window(key) and key != url:
                        victim = key
                        break
                if victim is None:
                    break
                self.segments.pop(victim)

    def _download(self, url):
        raw = self.download(url)
        segment = self.decode(raw)
        self._store(url, segment)
        return segment

    def get(self, url):
        with self.lock:
            cached = self.segments.get(url)
            if cached is not None:
                self._touch(url)
                return cached
            event = self.events.get(url)
            if event is None:
                event = threading.Event()
                self.events[url] = event
                owner = True
            else:
                owner = False

        if not owner:
            # Un altro thread sta già decodificando lo stesso segmento.
            event.wait(60)
            with self.lock:
                cached = self.segments.get(url)
                if cached is not None:
                    self._touch(url)
                    return cached
            return self._download(url)

        try:
            return self._download(url)
        finally:
            with self.lock:
                self.events.pop(url, None)
            event.set()

    def _worker(self):
        while True:
            with self.cond:
                while not self.queue:
                    self.cond.wait()
                url = self.queue.popleft()
            try:
                self.get(url)
            except Exception:
                pass

    def _start_workers(self):
        alive = [thread for thread in self.threads if thread.is_alive()]
        self.threads = alive
        while len(alive) < self.prefetch_workers:
            thread = threading.Thread(target=self._worker)
            thread.daemon = True
            thread.start()
            alive.append(thread)
            self.threads = alive

    def prefetch(self, urls):
        """Accoda i segmenti mancanti nell'ordine in cui il player li chiederà."""
        if not urls:
            return

        # La coda è protetta da cond, la cache da lock: due sezioni distinte.
        with self.cond:
            pending = set(self.queue)
        with self.lock:
            candidates = []
            for url in urls:
                if not url or url in pending:
                    continue
                if url in self.segments or url in self.events:
                    continue
                candidates.append(url)
                pending.add(url)

        if not candidates:
            return

        self._start_workers()

        with self.cond:
            room = self.prefetch_max - len(self.queue)
            if room > 0:
                self.queue.extend(candidates[:room])
            self.cond.notify_all()


class _ProxyServer(socketserver.ThreadingMixIn, http_server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def handle_error(self, request, client_address):
        # Connessioni chiuse dal player: non sono errori da loggare.
        if isinstance(sys.exc_info()[1], (socket.error, socket.timeout)):
            return
        socketserver.BaseServer.handle_error(self, request, client_address)


def _backend_for(path):
    """(prefisso, backend) per il path richiesto, oppure (None, None)."""
    parts = path.split('/')
    if len(parts) < 4 or parts[1] != 'p' or not parts[2]:
        return None, None
    sid = parts[2]
    with _BACKENDS_LOCK:
        backend = _BACKENDS.get(sid)
    if backend is None:
        return None, None
    return '/p/%s/' % sid, backend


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
        prefix, backend = _backend_for(parsed.path)
        if backend is None:
            self.send_error(404)
            return

        route = parsed.path[len(prefix):]
        params = parse_qs(parsed.query)
        upstream = params.get('u', [''])[0]

        if not upstream and route not in ('playlist.m3u8', 'video.m3u8',
                                          'audio.m3u8'):
            self.send_error(404)
            return

        try:
            if route in ('playlist.m3u8', 'variant.m3u8'):
                text, used_url = backend.playlist(upstream)
                if used_url:
                    data = rewrite_playlist(text, used_url, prefix)
                else:
                    # Master locale già composta dal canale (URL relativi).
                    data = text
                data = data.encode('utf-8')
                content_type = 'application/vnd.apple.mpegurl'

            elif route in ('video.m3u8', 'audio.m3u8'):
                if not hasattr(backend, 'stream_playlist'):
                    self.send_error(404)
                    return
                kind = route.split('.')[0]
                text, used_url = backend.stream_playlist(kind)
                data = rewrite_playlist(text, used_url, prefix,
                                        audio=(kind == 'audio'))
                data = data.encode('utf-8')
                content_type = 'application/vnd.apple.mpegurl'

            elif route in ('segment.ts', 'segment.aac'):
                if route.endswith('.aac') and hasattr(backend,
                                                      'audio_segment'):
                    data = backend.audio_segment(upstream)
                else:
                    data = backend.segment(upstream)
                content_type = 'audio/aac' if route.endswith('.aac') else 'video/mp2t'

            elif route == 'resource':
                data, content_type = backend.resource(upstream)

            else:
                self.send_error(404)
                return

        except Exception as exc:
            # Un segmento che esce dalla finestra live è normale: non è un
            # guasto del canale, quindi non lo segnaliamo come errore.
            if route.startswith('segment'):
                logger.info('%s proxy %s: %s' % (backend.name, route, exc))
            else:
                logger.error('%s proxy %s: %s' % (backend.name, route, exc))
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


class Proxy(object):
    """Server locale per un backend HLS."""

    def __init__(self, name, backend):
        self.name = name
        self.backend = backend
        self.lock = threading.Lock()
        self.server = None
        self.port = 0
        self.sid = ''

    def start(self):
        """Assegna un nuovo sid e avvia il server, se non è già attivo.

        Il sid precedente di questa istanza viene rimosso: dopo un cambio
        canale il player usa il nuovo URL e il vecchio backend non serve più.
        """
        sid = os.urandom(8).hex()
        with self.lock:
            old = self.sid
        with _BACKENDS_LOCK:
            _BACKENDS[sid] = self.backend
            if old and old != sid:
                _BACKENDS.pop(old, None)
            while len(_BACKENDS) > _BACKENDS_MAX:
                _BACKENDS.pop(next(iter(_BACKENDS)))

        with self.lock:
            if self.server is None:
                server = _ProxyServer(('127.0.0.1', 0), _ProxyHandler)
                self.port = server.server_address[1]
                self.server = server
                thread = threading.Thread(target=server.serve_forever)
                thread.daemon = True
                thread.start()
                logger.info('%s proxy avviato su 127.0.0.1:%d'
                            % (self.name, self.port))
            self.sid = sid
        return self.port, sid

    def url(self):
        return 'http://127.0.0.1:%d/p/%s/playlist.m3u8' % (self.port, self.sid)
