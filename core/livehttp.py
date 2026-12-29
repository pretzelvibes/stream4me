# -*- coding: utf-8 -*-
# ------------------------------------------------------------
# HTTP condiviso per i canali live (TimStreams, DaddyLive, StreamCorner)
# ------------------------------------------------------------
#
# Le richieste del proxy e delle API usano una sessione requests riutilizzata
# per thread: riusare la connessione TLS evita un handshake a ogni segmento.
# Qui sta la parte comune: sessione, override DNS, flush DNS dopo un errore di
# connessione e retry quando la keep-alive e' stata chiusa dal server.
#
# Ogni canale crea il proprio Client con il nome usato nei log, lo UA e gli
# header di default; i wrapper nei canali restano con la firma di sempre.

import threading
from urllib.parse import urlparse

from platformcode import logger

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


class Client(object):
    """Sessione HTTP thread-local con le utilità comuni ai canali live."""

    def __init__(self, name, user_agent='', headers=None, dns_override=False):
        self.name = name
        self.user_agent = user_agent or ''
        self.extra_headers = dict(headers or {})
        self.dns_override = dns_override
        self._local = threading.local()
        self._dns_lock = threading.Lock()
        self._dns_notice = False

    def install_dns_override(self):
        """Installa l'override DNS via DoH prima di creare una sessione."""
        if not self.dns_override:
            return
        with self._dns_lock:
            try:
                from core import resolverdns
                resolverdns.install_dns_override()
            except Exception as exc:
                if not self._dns_notice:
                    self._dns_notice = True
                    logger.info('%s: override DNS non disponibile (%s)'
                                % (self.name, exc))

    def session(self):
        session = getattr(self._local, 'session', None)
        if session is None and requests is not None:
            self.install_dns_override()
            session = requests.Session()
            # Alcuni CDN usano certificati non validi su dispositivi vecchi.
            session.verify = False
            headers = {}
            if self.user_agent:
                headers['User-Agent'] = self.user_agent
            headers.update(self.extra_headers)
            if headers:
                session.headers.update(headers)
            self._local.session = session
        return session

    def reset_session(self):
        session = getattr(self._local, 'session', None)
        if session is not None:
            try:
                session.close()
            except Exception:
                pass
        self._local.session = None

    def flush_dns(self, url):
        """Dimentica l'IP DoH del host dopo un errore di connessione."""
        try:
            hostname = urlparse(url).hostname
        except Exception:
            return
        if not hostname:
            return
        try:
            from core import resolverdns
            resolverdns.flush(hostname)
        except Exception:
            pass

    def get(self, url, headers=None, timeout=25, referer=None, retries=1,
            default_referer=None):
        """GET su sessione riusata, con un retry dopo il reset della sessione.

        default_referer puo' essere una stringa o una funzione valutata al
        momento della richiesta (serve a TimStreams, il cui host attivo cambia
        dopo un failover). Gli header espliciti hanno la precedenza.
        """
        session = self.session()
        if session is None:
            raise RuntimeError('modulo requests non disponibile')

        request_headers = {}
        fallback = (default_referer() if callable(default_referer)
                    else default_referer)
        chosen = referer or fallback
        if chosen:
            request_headers['Referer'] = chosen
        if headers:
            request_headers.update(headers)

        last_error = None
        for _attempt in range(retries + 1):
            try:
                return session.get(url, headers=request_headers, timeout=timeout)
            except Exception as exc:
                last_error = exc
                # Un errore di connessione può dipendere da un IP DoH non più
                # valido: lo togliamo dalla cache prima di riprovare.
                if (requests is not None and
                        isinstance(exc, requests.exceptions.ConnectionError)):
                    self.flush_dns(url)
                # Connessione keep-alive scaduta: la ricreiamo e riproviamo.
                self.reset_session()
                session = self.session()
                if session is None:
                    break
        raise last_error
