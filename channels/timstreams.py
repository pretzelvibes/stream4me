# -*- coding: utf-8 -*-
# ------------------------------------------------------------
# Canale per TimStreams
# ------------------------------------------------------------

import base64
import calendar
import re
import threading
import time
from datetime import datetime, timedelta, timezone


from urllib.parse import quote, urljoin, urlparse
from core import httptools, hlsproxy, liveevents, pngsegment, support
try:
    from core import bandwidth
except Exception:
    # Test offline con uno stub del pacchetto core: carica il modulo reale.
    import importlib.util
    import os
    import sys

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
    import requests
except Exception:
    requests = None

if requests is not None:
    try:
        from requests.packages.urllib3.exceptions import InsecureRequestWarning
        requests.packages.urllib3.disable_warnings(InsecureRequestWarning)
    except Exception:
        pass


typo = support.typo

# Il dominio principale arriva da channels.json; timstreams.co.rw è il dominio
# di riserva e serve la stessa API con gli stessi contenuti. Se il principale
# non risponde (down, bloccato dall'ISP o certificato non valido) si passa
# automaticamente all'altro, senza chiedere nulla all'utente.
_PRIMARY_HOST = support.config.get_channel_url().rstrip('/')
_BACKUP_HOST = 'https://timstreams.co.rw'
_HOSTS = []
for _candidate in (_PRIMARY_HOST, _BACKUP_HOST):
    if _candidate and _candidate not in _HOSTS:
        _HOSTS.append(_candidate)

host = _PRIMARY_HOST
API = host + '/api'
UA = httptools.get_user_agent()
BASE_HEADERS = {
    'User-Agent': UA,
    'Referer': host + '/',
    'Accept': 'application/json, text/html, */*'
}
API_TTL = 60
_CACHE = {}

# Dopo un failover si riprova il dominio principale ogni tanto, così si torna
# a usarlo quando guarisce senza pagare un timeout a ogni richiesta.
_PRIMARY_RETRY = 300.0
_primary_retry_at = 0.0

# Player/provider che questo canale non sa risolvere (pagine solo-JS, wrapper
# a token verso DASH/DRM, host spenti o che rispondono 403). Se una sorgente
# punta a uno di questi domini viene nascosta dalla lista. voe.sx non è qui:
# i replay vengono passati ai resolver generici dell'addon.
_UNSUPPORTED_HOSTS = (
    'xstream.st',
    'candyshop.st',
    'optimserve.shop',
    'liveon5.zip',
    'videocdn-4726.website',
    'foot2026.lat',
    'matchora.to',
    'gits74dwa4.45d4f5xxx.win',
    'la18hd.su',
    'streamxhd.com',
    'streamxhd1.com',
    'epiembeds.online',
    'wikisport.wiki',
    'streambetter.cyou',
    'vcdn-4728.website',
    'v4.sportsonlinne.click',
    'dembed.cfd',
    'getsugatensho.sbs',
    'pandecocogaming.sbs',
    'taifood-blog.asia',
    'cinevid.sbs',
    '104game.click',
    'streamec.st',
    'edgestream3.pro',
)


def _host_in(url, hosts=None):
    """True se l'host dell'URL è (o è sottodominio di) uno della lista."""
    try:
        host = urlparse(url).netloc.lower().split('@')[-1].split(':')[0]
    except Exception:
        return False
    return any(host == bad or host.endswith('.' + bad)
               for bad in (hosts or _UNSUPPORTED_HOSTS))


def _stream_supported(stream):
    """True se la sorgente ha un URL su un dominio risolvibile."""
    if not isinstance(stream, dict) or stream.get('vip'):
        return False
    url = (stream.get('url') or '').strip()
    return bool(url) and not _host_in(url)


def _source_supported(source):
    """True se almeno una sorgente del canale/evento è riproducibile."""
    return any(_stream_supported(stream)
               for stream in (source or {}).get('streams') or [])


def _set_active_host(candidate):
    """Rende attivo il dominio che ha risposto, così i referer lo seguono."""
    global host, API, _primary_retry_at

    candidate = (candidate or '').rstrip('/')
    if not candidate:
        return
    if candidate != _PRIMARY_HOST:
        # Anche se il backup era già attivo: il controllo del principale è
        # appena fallito e va rimandato, altrimenti lo si ritenterebbe a ogni
        # richiesta pagando un timeout.
        _primary_retry_at = time.time() + _PRIMARY_RETRY
    if candidate == host:
        return
    logger.info('timstreams: dominio attivo %s' % candidate)
    host = candidate
    API = host + '/api'
    BASE_HEADERS['Referer'] = host + '/'


def _api_hosts():
    """Domini da provare, a partire da quello attivo."""
    ordered = [host]
    retry_primary = (host != _PRIMARY_HOST
                     and time.time() >= _primary_retry_at)
    if retry_primary:
        # È passato abbastanza tempo: riproviamo il principale, che è la
        # scelta preferita quando è raggiungibile.
        ordered.insert(0, _PRIMARY_HOST)
    for candidate in _HOSTS:
        if candidate in ordered:
            continue
        if candidate == _PRIMARY_HOST and not retry_primary:
            # Dopo un failover il principale resta in pausa fino allo scadere
            # del timer, altrimenti ogni richiesta pagherebbe un timeout.
            continue
        ordered.append(candidate)
    return ordered


def _site_url(url):
    """Riscrive i link del sito (loghi) sul dominio attivo.

    Kodi scarica le immagini con il proprio stack di rete, quindi l'override
    DNS del canale non le copre: se il principale è bloccato, un logo assoluto
    su tim-streams.com non si vedrebbe. I due domini servono gli stessi file.
    """
    if not url:
        return url
    for base in _HOSTS:
        if url == base or url.startswith(base + '/'):
            return host + url[len(base):]
    return url


# ============================================================
# HTTP (sessioni riutilizzate per thread: meno handshake TLS)
# ============================================================

_LOCAL = threading.local()

_DNS_LOCK = threading.Lock()
_DNS_NOTICE = False


def _install_dns_override():
    """Attiva l'override DNS via DoH anche per le sessioni requests locali.

    TimStreams non passa da httptools, che è il punto in cui l'addon monta
    l'adapter responsabile dell'override: senza questa chiamata API, pagina,
    ticket e segmenti userebbero il DNS dell'ISP e i domini bloccati non si
    aprirebbero. La patch è globale e idempotente, quindi vale per tutte le
    richieste del processo; la si ripete alla creazione di ogni sessione così
    un cambio dell'impostazione ha effetto senza riavviare Kodi.
    """
    global _DNS_NOTICE

    with _DNS_LOCK:
        try:
            from core import resolverdns
            resolverdns.install_dns_override()
        except Exception as exc:
            if not _DNS_NOTICE:
                _DNS_NOTICE = True
                logger.info('timstreams: override DNS non disponibile (%s)' % exc)


def _session():
    session = getattr(_LOCAL, 'session', None)
    if session is None and requests is not None:
        _install_dns_override()
        session = requests.Session()
        session.verify = False
        session.headers.update({'User-Agent': UA})
        _LOCAL.session = session
    return session


def _reset_session():
    session = getattr(_LOCAL, 'session', None)
    if session is not None:
        try:
            session.close()
        except Exception:
            pass
    _LOCAL.session = None


def _flush_dns(url):
    """Dimentica l'IP DoH del host dopo un errore di connessione.

    CipherSuiteAdapter fa lo stesso per gli altri canali: la cache DNS dura
    un'ora e, se l'IP risolto non è più raggiungibile, senza questo flush
    ogni nuovo tentativo riproverebbe lo stesso indirizzo.
    """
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


def _http_get(url, headers=None, timeout=25, referer=None, retries=1):
    session = _session()
    if session is None:
        raise RuntimeError('requests non disponibile')

    request_headers = {
        'Referer': referer or _PROXY.get('referer') or (host + '/')
    }
    if headers:
        request_headers.update(headers)

    last_error = None
    for attempt in range(retries + 1):
        try:
            return session.get(url, headers=request_headers, timeout=timeout)
        except Exception as exc:
            last_error = exc
            # Un errore di connessione può dipendere da un IP DoH non più
            # valido: lo togliamo dalla cache prima di riprovare.
            if (requests is not None and
                    isinstance(exc, requests.exceptions.ConnectionError)):
                _flush_dns(url)
            # Connessione keep-alive scaduta: la ricreiamo e riproviamo una volta.
            _reset_session()
            session = _session()
    raise last_error


# ============================================================
# API
# ============================================================

def _api(path, force=False):
    """Legge un endpoint JSON della API, con una piccola cache.

    Prova il dominio attivo e, se non risponde, quello di riserva: il canale
    resta utilizzabile anche quando il principale è bloccato o spento.
    """
    if requests is None:
        logger.error('timstreams: modulo requests non disponibile')
        return {}

    now = time.time()
    cached = _CACHE.get(path)
    if not force and cached and now - cached[0] < API_TTL:
        return cached[1]

    for base in _api_hosts():
        headers = dict(BASE_HEADERS)
        headers['Referer'] = base + '/'
        try:
            response = _http_get(base + '/api' + path, headers=headers, timeout=15)
            response.raise_for_status()
            data = response.json()
        except Exception as exc:
            logger.error('timstreams API %s (%s): %s' % (path, base, exc))
            continue
        if not isinstance(data, dict) or not data:
            logger.error('timstreams API %s (%s): risposta vuota' % (path, base))
            continue
        _set_active_host(base)
        _CACHE[path] = (now, data)
        return data
    return {}


def _catalog_from_data(data):
    if not isinstance(data, dict):
        data = {}
    events = data.get('events') or []
    genres = data.get('genres') or []
    if not isinstance(events, list):
        events = []
    if not isinstance(genres, list):
        genres = []
    return {'events': events, 'genres': genres}


def get_catalog(force=False):
    return _catalog_from_data(_api('/live-upcoming', force=force))


# ============================================================
# Utility
# ============================================================

# La API restituisce orari senza fuso: il sito li interpreta come
# America/New_York (lo si vede nel bundle JS, costante `America/New_York`).
# Per mostrarli nel fuso del dispositivo passiamo per UTC e poi per l'ora
# locale del sistema. L'ora legale USA vale dal 2007 con queste regole.
_SITE_UTC_OFFSET_STD = -5 * 3600
_SITE_UTC_OFFSET_DST = -4 * 3600
_ISO_RE = re.compile(
    r'^\s*(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2})'
    r'(?::(\d{2}))?(?:\.(\d+))?\s*(Z|[+-]\d{2}:?\d{2})?\s*$'
)


def _nth_weekday_day(year, month, weekday, n):
    """Giorno del mese dell'n-esimo weekday (lunedì=0 ... domenica=6)."""
    first = datetime(year, month, 1)
    return 1 + (weekday - first.weekday()) % 7 + 7 * (n - 1)


def _site_offset(value):
    """Offset UTC del sito per un orario locale America/New_York."""
    start = datetime(value.year, 3, _nth_weekday_day(value.year, 3, 6, 2), 2, 0)
    end = datetime(value.year, 11, _nth_weekday_day(value.year, 11, 6, 1), 2, 0)
    if start <= value < end:
        return _SITE_UTC_OFFSET_DST
    return _SITE_UTC_OFFSET_STD


def parse_time(value):
    """Converte l'orario della API in UTC naive, utile per ordinare gli eventi.

    Gli orari senza fuso sono nel fuso del sito (America/New_York); se è
    presente un offset esplicito (Z o +HH:MM) viene usato quello.
    """
    if not value:
        return datetime.max

    match = _ISO_RE.match(str(value))
    if not match:
        return datetime.max

    year, month, day, hour, minute = [int(match.group(i)) for i in range(1, 6)]
    second = int(match.group(6) or 0)
    fraction = match.group(7) or ''
    microsecond = int((fraction + '000000')[:6])

    try:
        parsed = datetime(year, month, day, hour, minute, second, microsecond)
    except (ValueError, TypeError):
        return datetime.max

    zone = match.group(8)
    if zone and zone != 'Z':
        sign = 1 if zone[0] == '+' else -1
        digits = zone[1:].replace(':', '')
        offset = sign * (int(digits[:2]) * 60 + int(digits[2:4])) * 60
        return parsed - timedelta(seconds=offset)

    if zone == 'Z':
        return parsed

    # Nessun fuso: è l'ora locale del sito, la portiamo a UTC.
    return parsed - timedelta(seconds=_site_offset(parsed))


def format_time(value):
    """Mostra l'orario dell'evento nel fuso orario del dispositivo."""
    parsed = parse_time(value)
    if parsed == datetime.max:
        return str(value or '')
    try:
        # Da UTC naive a epoch, poi all'ora locale del sistema.
        epoch = calendar.timegm(parsed.utctimetuple())
        parsed = datetime.fromtimestamp(epoch)
    except Exception:
        pass
    return parsed.strftime('%d/%m %H:%M')


def _utc_now():
    """Ora corrente in UTC naive, nello stesso formato di parse_time()."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _event_is_live(event, now=None):
    """True se l'evento e' gia' iniziato, come il badge LIVE del sito.

    L'API restituisce anche gli eventi in programma della giornata e il sito
    marca come live tutti quelli con orario di inizio non successivo ad adesso.
    """
    event_time = parse_time((event or {}).get('time'))
    if event_time == datetime.max:
        return False
    if now is None:
        now = _utc_now()
    elif now.tzinfo is not None:
        now = now.astimezone(timezone.utc).replace(tzinfo=None)
    return event_time <= now


# Nomi dei generi tradotti in italiano con il dizionario condiviso dagli
# altri canali con eventi live; se un genere non è in elenco resta il nome
# originale restituito dalla API.
def _genre_label(name):
    return liveevents.sport_label(name)


def _genre_lookup(catalog=None):
    """Mappa genre_id -> (nome, {sub_genre_id: nome competizione})."""
    if catalog is None:
        catalog = get_catalog()

    lookup = {}
    for genre in catalog.get('genres') or []:
        categories = {}
        for category in genre.get('sub_categories') or []:
            categories[str(category.get('id'))] = category.get('name') or ''
        lookup[str(genre.get('id'))] = (_genre_label(genre.get('name')), categories)
    return lookup


def _event_details(event, lookup):
    """Restituisce (tipo di sport, competizione) per un evento."""
    info = (lookup or {}).get(str(event.get('genre')))
    if not info:
        return '', ''
    genre_name, categories = info
    return genre_name, categories.get(str(event.get('sub_genre')), '')


def _event_item(item, event, lookup=None):
    title = event.get('name') or 'Evento senza nome'
    genre_name, competition = _event_details(event, lookup)

    lines = []
    when = format_time(event.get('time'))
    if when:
        lines.append('[B]%s[/B]' % when)
    if genre_name:
        lines.append('Tipo: %s' % genre_name)
    if competition:
        lines.append('Competizione: %s' % competition)
    description = event.get('description') or ''
    if description:
        lines.append(description)

    return item.clone(
        title=title,
        fulltitle=title,
        plot='\n'.join(lines),
        thumbnail=_site_url(event.get('logo')) or '',
        fanart=_site_url(event.get('logo')) or '',
        kind='event',
        item_id=event.get('url') or '',
        event_time=event.get('time') or '',
        action='streams'
    )


def _channel_item(item, channel, genre_name=''):
    title = channel.get('name') or 'Canale senza nome'
    plot = 'Canale live'
    if genre_name:
        plot += '\nGenere: %s' % _genre_label(genre_name)

    return item.clone(
        title=title,
        fulltitle=title,
        plot=plot,
        thumbnail=_site_url(channel.get('logo')) or '',
        fanart=_site_url(channel.get('logo')) or '',
        kind='channel',
        item_id=channel.get('url') or '',
        action='streams'
    )


def _replay_item(item, replay):
    title = replay.get('name') or 'Replay senza nome'
    plot = 'Replay'
    if replay.get('date'):
        plot += '\nData: %s' % replay.get('date')

    return item.clone(
        title=title,
        fulltitle=title,
        plot=plot,
        thumbnail=_site_url(replay.get('logo')) or '',
        fanart=_site_url(replay.get('logo')) or '',
        kind='replay',
        item_id=replay.get('url') or '',
        action='streams'
    )


# ============================================================
# Menu
# ============================================================

@support.menu
def mainlist(item):
    top = [
        ('Eventi live', ['', 'featured_events']),
        ('Tutti gli eventi', ['', 'all_events']),
        ('Eventi per sport', ['', 'genres']),
        ('Canali Sport', ['', 'sports_channels']),
        ('Tutti i canali', ['', 'channel_genres']),
        ('Replay', ['', 'replays'])
    ]
    return locals()


def all_events(item):
    logger.debug()
    catalog = get_catalog()
    lookup = _genre_lookup(catalog)
    eventlist = sorted(
        (event for event in catalog['events'] if _source_supported(event)),
        key=lambda event: parse_time(event.get('time'))
    )
    return [_event_item(item, event, lookup) for event in eventlist]


def _notify_refresh_error():
    try:
        from platformcode import platformtools
        platformtools.dialog_notification(
            'TimStreams', 'Impossibile aggiornare la lista live',
            icon=1, time=5000, sound=False)
    except Exception:
        pass


def _live_event_items(item, catalog):
    lookup = _genre_lookup(catalog)
    now = _utc_now()
    # Gli eventi live sono quelli gia' iniziati, come la sezione Live Events
    # del sito: il flag `featured` della API indica solo gli eventi fissati in
    # home e ne taglia fuori la maggior parte.
    eventlist = [
        event for event in catalog['events']
        if _event_is_live(event, now) and _source_supported(event)
    ]
    eventlist.sort(key=lambda event: parse_time(event.get('time')))
    return [_event_item(item, event, lookup) for event in eventlist]


def _refresh_item(item):
    title = 'Aggiorna lista live'
    return item.clone(
        title=title,
        fulltitle=title,
        plot='Forza il ricaricamento della lista degli eventi live',
        kind='refresh',
        action='refresh_live'
    )


def _live_event_list(item, catalog):
    return [_refresh_item(item)] + _live_event_items(item, catalog)


def featured_events(item):
    logger.debug()
    return _live_event_list(item, get_catalog())


def refresh_live(item):
    logger.debug()
    logger.info('timstreams: aggiornamento manuale lista live')
    data = _api('/live-upcoming', force=True)
    if not data:
        cached = _CACHE.get('/live-upcoming')
        if cached and isinstance(cached[1], dict):
            logger.warning('timstreams: aggiornamento lista live fallito, uso cache')
            data = cached[1]
        else:
            logger.error('timstreams: aggiornamento lista live fallito')
            _notify_refresh_error()
    return _live_event_list(item, _catalog_from_data(data))


def genres(item):
    logger.debug()
    catalog = get_catalog()
    # Mostriamo solo gli sport che hanno almeno un evento in programma e con
    # una sorgente supportata: evita voci vuote o duplicate (es. i due
    # generi "TBA").
    used = set(str(event.get('genre')) for event in catalog['events']
               if _source_supported(event))

    itemlist = []
    for genre in catalog['genres']:
        if str(genre.get('id')) not in used:
            continue
        itemlist.append(item.clone(
            title=_genre_label(genre.get('name')) or 'Sport sconosciuto',
            genre_id=genre.get('id'),
            action='subgenres'
        ))
    return support.thumb(itemlist, genre=True)


def subgenres(item):
    logger.debug()
    genre_id = item.__dict__.get('genre_id')
    genre = next(
        (g for g in get_catalog()['genres'] if str(g.get('id')) == str(genre_id)),
        None
    )

    if not genre:
        return []

    categories = genre.get('sub_categories') or []
    if not categories:
        return events(item)

    itemlist = [item.clone(
        title='Tutte le competizioni',
        sub_genre_id=None,
        action='events'
    )]
    for category in categories:
        itemlist.append(item.clone(
            title=category.get('name') or 'Competizione sconosciuta',
            sub_genre_id=category.get('id'),
            action='events'
        ))

    return support.thumb(itemlist, genre=True)


def events(item):
    logger.debug()
    genre_id = item.__dict__.get('genre_id')
    sub_id = item.__dict__.get('sub_genre_id')

    catalog = get_catalog()
    lookup = _genre_lookup(catalog)

    eventlist = []
    for event in catalog['events']:
        if not _source_supported(event):
            continue
        if genre_id not in ('', None) and str(event.get('genre')) != str(genre_id):
            continue
        if sub_id not in ('', None) and str(event.get('sub_genre')) != str(sub_id):
            continue
        eventlist.append(event)

    eventlist.sort(key=lambda event: parse_time(event.get('time')))
    return [_event_item(item, event, lookup) for event in eventlist]


def channel_genres(item):
    logger.debug()
    data = _api('/channels')
    genres_list = data.get('genres') or []

    itemlist = [item.clone(
        title='Tutti i canali',
        genre_id='',
        action='channels'
    )]

    # Il canale è pensato per lo sport: mettiamo per primo il genere Sports.
    ordered = sorted(
        genres_list,
        key=lambda g: 0 if str(g.get('name', '')).lower() in ('sports', 'sport') else 1
    )
    for genre in ordered:
        itemlist.append(item.clone(
            title=_genre_label(genre.get('name')) or 'Genere sconosciuto',
            genre_id=genre.get('id'),
            action='channels'
        ))

    return support.thumb(itemlist, genre=True)


def sports_channels(item):
    logger.debug()
    data = _api('/channels')
    genres_list = data.get('genres') or []
    sports = next(
        (g for g in genres_list if str(g.get('name', '')).lower() in ('sports', 'sport')),
        None
    )
    if sports:
        return channels(item.clone(genre_id=sports.get('id')))
    return channels(item)


def channels(item):
    logger.debug()
    data = _api('/channels')
    genre_id = item.__dict__.get('genre_id')
    genres_map = {str(g.get('id')): g.get('name') for g in (data.get('genres') or [])}

    itemlist = []
    for channel in data.get('channels') or []:
        if genre_id not in ('', None) and str(channel.get('genre')) != str(genre_id):
            continue
        if not _source_supported(channel):
            continue
        itemlist.append(_channel_item(
            item, channel, genres_map.get(str(channel.get('genre')), '')
        ))

    itemlist.sort(key=lambda it: (it.title or '').lower())
    return itemlist


def replays(item):
    logger.debug()
    itemlist = [
        _replay_item(item, replay)
        for replay in (_api('/replays').get('replays') or [])
        if _source_supported(replay)
    ]
    itemlist.sort(key=lambda it: it.title.lower())
    return itemlist


# ============================================================
# Sorgenti
# ============================================================

def _get_source(kind, item_id):
    if kind == 'event':
        return next(
            (e for e in get_catalog()['events'] if str(e.get('url')) == str(item_id)),
            None
        )
    if kind == 'channel':
        return next(
            (c for c in (_api('/channels').get('channels') or [])
             if str(c.get('url')) == str(item_id)),
            None
        )
    if kind == 'replay':
        return next(
            (r for r in (_api('/replays').get('replays') or [])
             if str(r.get('url')) == str(item_id)),
            None
        )
    return None


def streams(item):
    logger.debug()
    kind = item.__dict__.get('kind') or ''
    item_id = item.__dict__.get('item_id') or ''
    source = _get_source(kind, item_id)

    if not source:
        logger.error('timstreams: sorgente non trovata (%s %s)' % (kind, item_id))
        return []

    itemlist = []
    for index, stream in enumerate(source.get('streams') or []):
        url = stream.get('url') or ''
        if not url or not _stream_supported(stream):
            continue
        name = stream.get('name') or 'Sorgente %d' % (index + 1)
        itemlist.append(item.clone(
            title=name,
            url=url,
            stream_name=name,
            kind=kind,
            item_id=item_id,
            action='findvideos'
        ))

    if not itemlist:
        logger.info('timstreams: nessuna sorgente libera disponibile')
    return itemlist


# ============================================================
# Risoluzione del player
# ============================================================

def _decode_player_js(html):
    """
    Il player è protetto da uno script offuscato che costruisce il codice con eval.
    Lo script contiene un array di numeri e due chiavi XOR; ricostruiamo il codice
    per leggere il ticketUrl.
    """
    scripts = re.findall(r'<script[^>]*>([\s\S]*?)</script>', html, re.I)
    for script in scripts:
        if 'window["ev"+"al"]' not in script and "window['ev'+'al']" not in script:
            continue
        array_match = re.search(r'var\s+(_\w+)\s*=\s*\[([0-9,\s]+)\]', script)
        keys_match = re.search(
            r',\s*_\w+\s*=\s*(\d+)\s*,\s*_\w+\s*=\s*(\d+)\s*,', script
        )
        if not array_match or not keys_match:
            continue
        try:
            numbers = ''.join(array_match.group(2).split())
            values = [int(value) for value in numbers.split(',') if value]
            key = int(keys_match.group(1))
            subtract = int(keys_match.group(2))
            decoded = ''.join(
                chr(((value ^ key) - subtract + 256) % 256) for value in values
            )
            if 'ticketUrl' in decoded:
                return decoded
        except Exception:
            continue
    return ''


def _unpack_ticket(data, ticket):
    """Decodifica il ticket XOR restituito dal player."""
    if not data:
        return ''
    token = ticket.rsplit('/', 1)[-1]
    if not token:
        return ''
    raw = bytearray(data)
    token_len = len(token)
    first = raw[0]
    output = bytearray()
    for index in range(1, len(raw)):
        output.append(
            raw[index]
            ^ ord(token[(index - 1) % token_len])
            ^ ((first + index - 1) & 255)
        )
    return output.decode('utf-8', 'replace').strip()


def _extract_media_playlist(url, referer):
    """
    Segue un eventuale master playlist fino alla playlist multimediale.
    Restituisce (url_playlist, testo).
    """
    def fetch(target):
        response = _http_get(target, referer=referer, timeout=(5, 15))
        # Il CDN pu� rispondere 404 con un corpo di poche righe: senza questo
        # controllo il testo verrebbe pubblicato come playlist.
        response.raise_for_status()
        text = response.text
        if not _is_playlist(text):
            raise IOError('risposta non HLS (%d byte)' % len(text or ''))
        return text

    text = fetch(url)
    for _ in range(3):
        if '#EXT-X-STREAM-INF' not in text and '#EXT-X-MEDIA:' not in text:
            return url, text
        variant = next(
            (line.strip() for line in text.splitlines()
             if line.strip() and not line.strip().startswith('#')),
            ''
        )
        if not variant:
            return url, text
        url = urljoin(url, variant)
        text = fetch(url)
    return url, text


def _tag_attributes(tag):
    """Attributi KEY=VALUE di un tag HLS (es. #EXT-X-STREAM-INF:...)."""
    body = tag.split(':', 1)[1] if ':' in tag else ''
    attributes = {}
    for match in re.finditer(r'([A-Z0-9-]+)=("([^"]*)"|[^,]*)', body):
        value = match.group(3)
        if value is None:
            value = match.group(2).strip().strip('"')
        attributes[match.group(1)] = value
    return attributes


def _parse_master_playlist(text, base_url):
    """Prima variante video ed eventuale rendition audio separata del master.

    Restituisce (riga_stream_inf, url_variante, riga_media_audio, url_audio).
    L'audio separato esiste solo se il master dichiara #EXT-X-MEDIA TYPE=AUDIO
    con URI: in quel caso il TS della variante non contiene tracce audio e
    inputstream.adaptive va informato con un master, altrimenti presume
    l'audio incluso nel TS e il reader va subito in EOF.
    """
    lines = [line.strip() for line in (text or '').splitlines()]
    variant_line = ''
    variant_url = ''
    variant_attrs = {}
    for index, line in enumerate(lines):
        if not line.startswith('#EXT-X-STREAM-INF'):
            continue
        for candidate in lines[index + 1:]:
            if not candidate:
                continue
            if candidate.startswith('#'):
                break
            variant_line = line
            variant_url = urljoin(base_url, candidate)
            variant_attrs = _tag_attributes(line)
            break
        if variant_url:
            break

    audio_candidates = []
    for line in lines:
        if not line.startswith('#EXT-X-MEDIA:'):
            continue
        attrs = _tag_attributes(line)
        if attrs.get('TYPE') != 'AUDIO' or not attrs.get('URI'):
            continue
        audio_candidates.append((line, attrs))

    group = variant_attrs.get('AUDIO', '')
    if group:
        matching = [item for item in audio_candidates
                    if item[1].get('GROUP-ID') == group]
        if matching:
            audio_candidates = matching

    audio_line = ''
    audio_url = ''
    if audio_candidates:
        chosen = next((item for item in audio_candidates
                       if item[1].get('DEFAULT') == 'YES'),
                      audio_candidates[0])
        audio_line = chosen[0]
        audio_url = urljoin(base_url, chosen[1]['URI'])

    return variant_line, variant_url, audio_line, audio_url


def _extract_streams(url, referer):
    """Come _extract_media_playlist, ma conserva il master e l'audio separato.

    Restituisce (url_playlist_video, testo_video, master_info, url_audio).
    Scarica il master una sola volta e segue la prima variante video; se il
    master dichiara una rendition audio con URI, ne conserva tag e URL.
    """
    def fetch(target):
        response = _http_get(target, referer=referer, timeout=(5, 15))
        response.raise_for_status()
        text = response.text
        if not _is_playlist(text):
            raise IOError('risposta non HLS (%d byte)' % len(text or ''))
        return response.url or target, text

    media_url, text = fetch(url)
    master_info = {'variant_line': '', 'audio_line': ''}
    audio_url = ''

    for _ in range(3):
        if '#EXT-X-STREAM-INF' not in text and '#EXT-X-MEDIA:' not in text:
            break
        variant_line, variant_url, audio_line, found_audio = (
            _parse_master_playlist(text, media_url)
        )
        if not variant_url:
            break
        if variant_line and audio_line and found_audio:
            master_info = {
                'variant_line': variant_line,
                'audio_line': audio_line,
            }
            audio_url = found_audio
        media_url, text = fetch(variant_url)

    return media_url, text, master_info, audio_url


# ============================================================
# Nuovo player: meta "tk" + ticket /p/<token>
# ============================================================

# Il bundle del player costruisce l'host del ticket concatenando tre pezzi:
# 'https://ti' + 'ms-001.ser' + 'vehttp.com'. Il valore è stabile, ma se il
# sito lo cambia proviamo a ricavarlo dal bundle (vedi _ticket_host_from_bundle).
_TICKET_DEFAULT_HOST = 'https://tims-001.servehttp.com'
_TICKET_HOST_CACHE = {}
_TICKET_HOST_LOCK = threading.Lock()

_BUNDLE_ALPHABET = (
    'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789+/='
)
_BUNDLE_STANDARD = (
    'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/='
)
_BUNDLE_TABLE = dict(zip(_BUNDLE_ALPHABET, _BUNDLE_STANDARD))


def _meta_content(html, name):
    """Contenuto di un <meta name="...">, in qualunque ordine di attributi."""
    pattern = (
        r'<meta[^>]+name\s*=\s*["\']%s["\'][^>]*'
        r'content\s*=\s*["\']([^"\']+)' % re.escape(name)
    )
    match = re.search(pattern, html or '', re.I)
    if match:
        return match.group(1).strip()
    pattern = (
        r'<meta[^>]+content\s*=\s*["\']([^"\']+)["\'][^>]*'
        r'name\s*=\s*["\']%s["\']' % re.escape(name)
    )
    match = re.search(pattern, html or '', re.I)
    return match.group(1).strip() if match else ''


def _bundle_url(html, page_url):
    """URL del bundle JS del player (può essere caricato da uno script inline)."""
    match = re.search(
        r'<script[^>]+src\s*=\s*["\']([^"\']*bundle\.js[^"\']*)',
        html or '', re.I
    )
    if not match:
        match = re.search(
            r'\.src\s*=\s*["\']([^"\']*bundle\.js[^"\']*)',
            html or '', re.I
        )
    return urljoin(page_url, match.group(1)) if match else ''


def _bundle_decode(text):
    """Decodifica una stringa dell'array offuscato del bundle."""
    translated = ''.join(_BUNDLE_TABLE.get(char, char) for char in text)
    translated += '=' * ((4 - len(translated) % 4) % 4)
    try:
        return base64.b64decode(translated).decode('utf-8', 'replace')
    except Exception:
        return ''


def _bundle_number(expression):
    """Valuta in modo sicuro una semplice espressione aritmetica."""
    try:
        import ast
        tree = ast.parse(expression, mode='eval')
    except Exception:
        return None

    def value(node):
        if isinstance(node, ast.Expression):
            return value(node.body)
        if hasattr(ast, 'Constant') and isinstance(node, ast.Constant):
            if isinstance(node.value, (int, float)):
                return node.value
            raise ValueError
        if hasattr(ast, 'Num') and isinstance(node, ast.Num):
            return node.n
        if isinstance(node, ast.UnaryOp):
            operand = value(node.operand)
            if isinstance(node.op, ast.USub):
                return -operand
            if isinstance(node.op, ast.UAdd):
                return operand
            raise ValueError
        if isinstance(node, ast.BinOp):
            left = value(node.left)
            right = value(node.right)
            if isinstance(node.op, ast.Add):
                return left + right
            if isinstance(node.op, ast.Sub):
                return left - right
            if isinstance(node.op, ast.Mult):
                return left * right
            if isinstance(node.op, ast.Div):
                return float(left) / float(right)
            raise ValueError
        raise ValueError

    try:
        return value(tree)
    except Exception:
        return None


def _bundle_strings(js):
    """Array di stringhe usato dal decoder del bundle."""
    start = js.find('function K(){var VW=[')
    if start < 0:
        return []
    start = js.find('[', start)
    depth = 0
    for position in range(start, len(js)):
        char = js[position]
        if char == '[':
            depth += 1
        elif char == ']':
            depth -= 1
            if depth == 0:
                return re.findall(
                    r"'((?:[^'\\]|\\.)*)'", js[start:position + 1]
                )
    return []


def _bundle_host(js):
    """Estrae l'host del ticket dal bundle offuscato del player."""
    strings = _bundle_strings(js)
    if not strings:
        return ''

    offset_match = re.search(
        r'function W\(b,I\)\{b\s*=\s*b-\(([^)]*)\);', js
    )
    offset = _bundle_number(offset_match.group(1)) if offset_match else 402
    if offset is None:
        offset = 402
    offset = int(offset)

    target_match = re.search(r'\}\(K,([^)]*)\),function\(b\)', js)
    target = _bundle_number(target_match.group(1)) if target_match else None
    check_match = re.search(r'try\{var P=([^;]+);if\(P===I\)', js)
    check = check_match.group(1) if check_match else ''

    # L'array viene ruotato finché il checksum non coincide col valore atteso.
    if target is None or not check:
        return ''
    size = len(strings)
    solved = False
    for _ in range(size + 1):
        def parse_int(match):
            text = _bundle_decode(
                strings[(int(match.group(1), 0) - offset) % size]
            )
            leading = re.match(r'\s*[+-]?\d+', text)
            return leading.group(0).strip() if leading else '0'

        expanded = re.sub(
            r'parseInt\(\s*[A-Za-z_$][\w$]*\(\s*'
            r'(0x[0-9a-fA-F]+|\d+)\s*\)\s*\)',
            parse_int, check
        )
        value = _bundle_number(expanded)
        if value is not None and abs(value - target) < 0.5:
            solved = True
            break
        strings.append(strings.pop(0))
    if not solved:
        return ''

    # 'https://...' + Kd(0x...) + Kd(0x...)  ->  host completo.
    pattern = (
        r"(['\"])(https?://[^'\"]*)\1"
        r"((?:\s*\+\s*[A-Za-z_$][\w$]*\(\s*"
        r"(?:0x[0-9a-fA-F]+|\d+)\s*\))+)"
    )
    for match in re.finditer(pattern, js):
        host = match.group(2)
        for index in re.findall(
                r'\(\s*(0x[0-9a-fA-F]+|\d+)\s*\)', match.group(3)):
            host += _bundle_decode(
                strings[(int(index, 0) - offset) % size]
            )
        if re.match(r'^https?://[a-z0-9.-]+\.[a-z]{2,}$', host):
            return host
    return ''


def _ticket_host_from_bundle(html, stream_page):
    """Host del ticket letto dal bundle, con cache per versione."""
    bundle = _bundle_url(html, stream_page)
    if not bundle:
        return ''
    with _TICKET_HOST_LOCK:
        if bundle in _TICKET_HOST_CACHE:
            return _TICKET_HOST_CACHE[bundle]
    try:
        response = _http_get(bundle, headers={'Referer': stream_page},
                             timeout=(5, 20), retries=0)
        response.raise_for_status()
        found = _bundle_host(response.text)
    except Exception as exc:
        logger.info('timstreams: host ticket non ricavabile (%s)' % exc)
        found = ''
    if found:
        # Non memorizziamo i fallimenti: possono dipendere da un timeout
        # temporaneo e vanno ritentati alla prossima risoluzione.
        with _TICKET_HOST_LOCK:
            _TICKET_HOST_CACHE[bundle] = found
    return found


def _ticket_from_token(token, base, stream_page):
    """Chiede il ticket a /p/<token> e ne decodifica la playlist firmata."""
    ticket = base.rstrip('/') + '/p/' + quote(token)
    response = _http_get(ticket, headers={'Referer': stream_page},
                         timeout=_TICKET_TIMEOUT, retries=0)
    if response.status_code in (403, 404, 410):
        return None
    response.raise_for_status()
    master_url = _unpack_ticket(response.content, ticket)
    if not master_url.startswith('http'):
        return None
    return ticket, master_url


def _resolve_stream_full(stream_url):
    """
    Apre la pagina del player, recupera il ticket e lo decodifica.
    Restituisce un dict con playlist video, master e audio separato (se c'è).
    """
    response = _http_get(stream_url, headers={'Referer': host + '/'},
                         timeout=(5, 15))
    response.raise_for_status()
    html = response.text
    stream_page = response.url

    ticket = ''
    master_url = ''

    # Nuovo player: il token sta nel meta "tk" e il ticket si chiede a parte.
    token = _meta_content(html, 'tk')
    if token:
        bases = [_TICKET_DEFAULT_HOST]
        result = None
        for base in bases:
            try:
                result = _ticket_from_token(token, base, stream_page)
            except Exception as exc:
                logger.info('timstreams: ticket %s non riuscito (%s)'
                            % (base, exc))
                result = None
            if result:
                break
        if result is None:
            # L'host noto non risponde: lo ricaviamo dal bundle del player.
            base = _ticket_host_from_bundle(html, stream_page)
            if base and base not in bases:
                try:
                    result = _ticket_from_token(token, base, stream_page)
                except Exception as exc:
                    logger.info('timstreams: ticket %s non riuscito (%s)'
                                % (base, exc))
                    result = None
        if result is not None:
            ticket, master_url = result

    if not master_url:
        # Vecchio player: script offuscato che contiene direttamente ticketUrl.
        player_js = _decode_player_js(html)
        ticket_match = re.search(
            r'"ticketUrl"\s*:\s*"([^"]+)"', player_js or html
        )
        if not ticket_match:
            raise ValueError('token del player non trovato')

        ticket = urljoin(stream_page,
                         ticket_match.group(1).replace('\\/', '/'))
        ticket_response = _http_get(ticket, headers={'Referer': stream_page},
                                    timeout=(5, 15))
        ticket_response.raise_for_status()

        master_url = _unpack_ticket(ticket_response.content, ticket)
        if not master_url.startswith('http'):
            raise ValueError('ticket non valido')

    media_url, video_text, master_info, audio_url = _extract_streams(
        master_url, stream_page
    )
    return {
        'media_url': media_url,
        'video_text': video_text,
        'video_base': media_url,
        'stream_page': stream_page,
        'ticket_url': ticket,
        'master_info': master_info,
        'audio_url': audio_url,
    }


_RESOLVE_TLS = threading.local()


def _resolve_stream(stream_url):
    """
    Apre la pagina del player, recupera il ticket e lo decodifica.
    Restituisce (url_playlist_media, url_pagina_stream, url_ticket).
    """
    resolved = _resolve_stream_full(stream_url)
    _RESOLVE_TLS.last = resolved
    if not getattr(_RESOLVE_TLS, 'defer', False):
        with _PROXY_LOCK:
            _PROXY['master_info'] = resolved['master_info']
            _PROXY['audio_url'] = resolved['audio_url']
    return (resolved['media_url'], resolved['stream_page'],
            resolved['ticket_url'])


# ============================================================
# Decodifica dei segmenti PNG -> MPEG-TS
# ============================================================

# Il decoder vero e' in core/pngsegment.py, condiviso con StreamCorner.
# Quando Pillow e' disponibile (addon di sistema script.module.pil su Android,
# site-packages su Windows/Linux) la decodifica e' in C e dura pochi ms; il
# fallback Python resta per le build che non includono Pillow.


def decode_segment(data):
    return pngsegment.decode_segment(data)


# ============================================================
# Proxy HTTP locale (playlist + segmenti decodificati)
# ============================================================

_PROXY_LOCK = threading.Lock()
_REFRESH_LOCK = threading.Lock()
# URL attualmente presenti nella playlist servita al player.
_LIVE_URLS = set()

_PROXY = {
    'media_url': '',
    'stream_page': '',
    'referer': host + '/',
    'master_info': {},
    'audio_url': ''
}

# Playlist live servita dalla cache locale.
#
# Ogni ticket produce una playlist "fotografia" che non avanza mai: la stessa
# URL resta ferma anche per minuti e il player, dopo aver consumato i 4
# segmenti (15-24 s), si ferma. La finestra avanza solo chiedendo un nuovo
# ticket, che costa 1-4 s ed è molto più economico della risoluzione completa
# (pagina + JS + ticket: 10-30 s). Le finestre successive si sovrappongono
# (verificato sui PTS), quindi il flusso resta continuo.
#
# Qui l'ultima playlist buona viene servita subito al player e un thread la
# rinnova ogni pochi secondi chiedendo un nuovo ticket. La risoluzione
# completa si fa solo se il ticket smette di funzionare.
#
# I segmenti delle finestre successive vengono accumulati invece di essere
# sostituiti: inputstream.adaptive ha una latenza live di 16 s, più lunga di
# una finestra da 15 s. Con la sola finestra corrente il player non trova il
# punto da cui ripartire e a ogni salto di sequenza svuota il buffer; con
# 30-40 s di segmenti ha sempre un punto valido e assorbe i vuoti del server.
_LIVE_LOCK = threading.Lock()
_LIVE = {
    'text': '',            # ultima playlist multimediale valida (originale)
    'base_url': '',        # URL per risolvere i segmenti relativi
    'sequence': -1,        # #EXT-X-MEDIA-SEQUENCE dell'ultima playlist
    'segments': [],        # [(sequenza, durata, url)] accumulati
    'emit_last': -1,       # sequenza dell'ultimo segmento pubblicato
    'fetched_at': 0.0,     # ultima lettura riuscita
    'changed_at': 0.0,     # ultima volta che la finestra è avanzata
    'target': 4.0,         # #EXT-X-TARGETDURATION della playlist
    'last_try': 0.0,       # ultimo tentativo (anche fallito)
    'last_request': 0.0,   # ultima richiesta del player
    'started_at': 0.0,     # avvio dello stream corrente
    'failures': 0,         # errori consecutivi
    'busy': False,         # un aggiornamento è in corso
    'full_busy': False,    # una risoluzione completa è in corso
    'priming': False,      # primo riempimento in corso
    'primed': threading.Event(),
    'last_full': 0.0,      # ultima risoluzione completa
    'full_retry': 0,       # risoluzioni complete consecutive senza novità
    'frozen_noticed': False,  # blocco già segnalato per questo stream
    'generation': 0,       # cambia ad ogni nuovo stream
    'thread': None,
    'thread_gen': -1
}

# Il ticket della sessione corrente. Va riusato per ottenere finestre nuove:
# è la via più rapida e non richiede di rieseguire il player JS.
_TICKET_LOCK = threading.Lock()
_TICKET = {'url': '', 'referer': ''}

# Finestra della rendition audio separata (HLS #EXT-X-MEDIA TYPE=AUDIO).
# Stessa struttura di _LIVE: il player ha due playlist figlie (video e audio)
# quando il master separa l'audio dal TS video.
_AUDIO_LOCK = threading.Lock()
_AUDIO_URLS = set()
_AUDIO = {
    'text': '',
    'base_url': '',
    'sequence': -1,
    'segments': [],
    'emit_last': -1,
    'target': 4.0,
    'fetched_at': 0.0,
    'last_try': 0.0,
    'last_request': 0.0,
    'failures': 0,
    'busy': False,
    'priming': False,
    'primed': threading.Event(),
    'generation': 0
}
_AUDIO_REFRESH_EVERY = 4.0  # la finestra audio avanza più lentamente

_LIVE_TIMEOUT = (4, 8)     # (connect, read): niente attese di 25 secondi
_TICKET_TIMEOUT = (10, 15)  # il ticket a volte impiega 2-4 s
_LIVE_INTERVAL = 0.5       # passo del thread di aggiornamento
_LIVE_REFRESH_EVERY = 2.0  # ogni quanto chiedere una finestra nuova
_LIVE_IDLE = 30.0          # senza richieste del player l'updater si ferma
_LIVE_FULL_EVERY = 6.0     # attesa base fra due risoluzioni complete
_LIVE_FULL_BACKOFF = 60.0  # attesa massima quando la finestra resta ferma
_LIVE_FROZEN_RETRIES = 4   # full resolve identiche prima di segnalare il blocco
_LIVE_PRIME_TRIES = 3
_LIVE_PRIME_WAIT = 25.0


def _is_playlist(text):
    """True se il testo � un manifest HLS e non una pagina d'errore.

    I CDN rispondono a volte con un corpo di poche righe ("Not Found") anche
    senza uno stato HTTP di errore: senza questo controllo quel testo verrebbe
    trattato come playlist, generando segmenti con durata zero.
    """
    return bool(text) and '#EXTM3U' in text[:200]


def _is_media_playlist(text):
    """True se il testo � una playlist multimediale (non un master)."""
    if not _is_playlist(text):
        return False
    if '#EXT-X-STREAM-INF' in text or '#EXT-X-MEDIA:' in text:
        return False
    return '#EXTINF' in text


def _fetch_playlist_once(url):
    """Legge una playlist senza rifare la risoluzione completa.

    Timeout corti: durante un blocco del server non vogliamo tenere occupato
    un thread per decine di secondi.
    """
    response = _http_get(url, timeout=_LIVE_TIMEOUT, retries=0)
    if response.status_code in (403, 404, 410):
        raise IOError('playlist non disponibile (%s)' % response.status_code)
    response.raise_for_status()
    text = response.text
    if not _is_playlist(text):
        raise IOError('risposta non HLS (%d byte)' % len(text or ''))
    return text, (response.url or url)


def _playlist_entries(text, base_url):
    """[(sequenza, durata, url)] di una playlist multimediale.

    La media-sequence è l'unico identificativo stabile di un segmento: gli URL
    possono cambiare firma fra un ticket e l'altro, la sequenza no.
    """
    if not text or '#EXT-X-STREAM-INF' in text or '#EXT-X-MEDIA:' in text:
        return []
    sequence = _playlist_sequence(text)
    if sequence < 0:
        sequence = 0
    entries = []
    duration = 0.0
    index = 0
    for line in text.splitlines():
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
        # Un segmento senza durata valida non va mai pubblicato: il player
        # calcola l'anticipo live dividendo per la durata del segmento e un
        # valore zero lo farebbe terminare (divisione per zero in
        # inputstream.adaptive).
        if duration > 0:
            entries.append((
                sequence + index,
                duration,
                urljoin(base_url, stripped)
            ))
        index += 1
        duration = 0.0
    return entries


def _playlist_segments(text, base_url):
    """URL assoluti dei segmenti di una playlist multimediale."""
    return [url for _seq, _duration, url in _playlist_entries(text, base_url)]


def _playlist_sequence(text):
    """Numero di sequenza della playlist (-1 se assente)."""
    match = re.search(r'#EXT-X-MEDIA-SEQUENCE:(\d+)', text or '')
    return int(match.group(1)) if match else -1


def _playlist_target(text):
    """Durata nominale di un segmento (#EXT-X-TARGETDURATION)."""
    match = re.search(r'#EXT-X-TARGETDURATION:\s*([0-9.]+)', text or '')
    try:
        return float(match.group(1)) if match else 0.0
    except (TypeError, ValueError):
        return 0.0


def _build_playlist(source_text, segments):
    """Playlist locale con i segmenti accumulati.

    Le sequenze sono rinumerate in modo contiguo: quando il server salta da
    una finestra all'altra (anche di sette posizioni) non devono apparire
    buchi, altrimenti il player crede che manchino dei segmenti.

    Del manifest sorgente si tengono solo le direttive valide per l'intera
    playlist (versione e segmenti indipendenti). Gli eventi lunghi come
    Floracing includono nell'header l'intera cronologia dell'evento:
    #EXT-X-DISCONTINUITY, #EXT-X-DISCONTINUITY-SEQUENCE, #EXT-X-DATERANGE,
    #EXT-X-START, #EXT-X-PLAYLIST-TYPE:EVENT. Copiando
    #EXT-X-DISCONTINUITY prima della finestra locale, inputstream.adaptive
    #crea un secondo periodo e lascia la rappresentazione originale senza
    #segmenti né contenitore ("unhandled representation container type"),
    #disabilitando il video. Le vecchie DATERANGE inoltre non corrispondono
    #più ai segmenti pubblicati.
    """
    lines = ['#EXTM3U']
    for line in (source_text or '').splitlines():
        stripped = line.strip()
        if (stripped.startswith('#EXT-X-VERSION')
                or stripped == '#EXT-X-INDEPENDENT-SEGMENTS'):
            if stripped not in lines:
                lines.append(stripped)

    longest = max([duration for _seq, duration, _url in segments] + [0.0])
    lines.append('#EXT-X-TARGETDURATION:%d' % max(1, int(longest + 0.999)))
    lines.append('#EXT-X-MEDIA-SEQUENCE:%d' % segments[0][0])
    for _seq, duration, url in segments:
        lines.append('#EXTINF:%.3f,' % duration)
        lines.append(url)
    return '\n'.join(lines) + '\n'


def _live_stale_limit():
    """Da quanti secondi una finestra ferma va considerata bloccata.

    Una finestra contiene quattro segmenti: se non avanza per metà della sua
    durata il player rischia di restare a secco. Sui canali (4 s per segmento)
    sono 8 s; sugli eventi (6 s) 12 s.
    """
    with _LIVE_LOCK:
        target = _LIVE['target'] or 4.0
    return max(6.0, 2.0 * target)


def _merge_window(state, text, base_url):
    """Unisce la nuova finestra ai segmenti già noti di una playlist live.

    Il server consegna quattro segmenti per volta, che si sovrappongono alla
    finestra precedente: accumulandoli la playlist locale resta più lunga di
    una singola finestra, così il player ha sempre da dove ripartire.

    Restituisce (cambiata, segmenti): cambiata è None se la finestra va
    ignorata (vuota o più vecchia di quella già pubblicata). Lo stato deve
    essere già protetto dal lock del chiamante.
    """
    entries = _playlist_entries(text, base_url)
    if not entries:
        return None, []

    newest = entries[-1][0]
    if state['sequence'] >= 0 and newest < state['sequence']:
        # Una risoluzione in background può finire dopo che il ticket ha
        # già consegnato una finestra più recente: non riavvolgiamo il
        # player con una playlist vecchia. Un salto enorme invece è un
        # riavvio della numerazione lato server e va accettato.
        if state['sequence'] - newest < 1000:
            return None, []

    known = dict((seq, (duration, url))
                 for seq, duration, url in state['segments'])
    previous_newest = state['sequence']
    for seq, duration, url in entries:
        known[seq] = (duration, url)

    # Quante posizioni nuove sono state aggiunte in coda: serve a
    # rinumerare le sequenze senza buchi.
    appended = len([seq for seq, _d, _u in entries if seq > previous_newest])
    if previous_newest < 0:
        emit_last = newest
    else:
        emit_last = state['emit_last'] + appended

    target = _playlist_target(text) or state['target'] or 4.0
    window = max(6, min(10, int(round(30.0 / target))))
    ordered = sorted(known)[-window:]
    segments = [(seq, known[seq][0], known[seq][1]) for seq in ordered]
    first_emit = max(0, emit_last - len(segments) + 1)
    emit_last = first_emit + len(segments) - 1
    emitted = [
        (first_emit + index, duration, url)
        for index, (_seq, duration, url) in enumerate(segments)
    ]

    changed = newest != previous_newest
    state['segments'] = segments
    state['emit_last'] = emit_last
    state['text'] = _build_playlist(text, emitted)
    state['base_url'] = base_url
    state['sequence'] = newest
    if target > 0:
        state['target'] = target
    return changed, segments


def _live_publish(text, base_url):
    """Unisce la nuova finestra video e aggiorna la playlist locale.

    Restituisce True se la finestra è avanzata: serve all'updater per capire
    se una risoluzione completa ha prodotto qualcosa di nuovo.
    """
    global _LIVE_URLS

    now = time.time()
    with _LIVE_LOCK:
        changed, segments = _merge_window(_LIVE, text, base_url)
        if changed is None:
            return False
        _LIVE['fetched_at'] = now
        if changed:
            # La finestra è avanzata: il feed non è fermo, quindi si tornano
            # a fare le risoluzioni complete alla cadenza normale.
            _LIVE['changed_at'] = now
            _LIVE['full_retry'] = 0
            _LIVE['frozen_noticed'] = False
        _LIVE['failures'] = 0

    _LIVE_URLS = set(url for _seq, _duration, url in segments)

    # La deduplica per URL evita di riscaricare i segmenti già presenti;
    # quelli vecchi restano in coda solo se sono ancora nella finestra.
    _segments.prefetch([url for _seq, _duration, url in segments])
    return changed


def _audio_publish(text, base_url):
    """Finestra locale della rendition audio separata."""
    global _AUDIO_URLS

    now = time.time()
    with _AUDIO_LOCK:
        changed, segments = _merge_window(_AUDIO, text, base_url)
        if changed is None:
            return False
        _AUDIO['fetched_at'] = now
        _AUDIO['failures'] = 0

    _AUDIO_URLS = set(url for _seq, _duration, url in segments)
    _audio_segments.prefetch([url for _seq, _duration, url in segments])
    return changed


def _refresh_audio(gen=None):
    """Aggiorna la playlist dell'audio separato, se lo stream ne ha una."""
    url = _PROXY.get('audio_url') or ''
    if not url:
        return False

    with _AUDIO_LOCK:
        if gen is not None and gen != _AUDIO['generation']:
            return False
        gen = _AUDIO['generation']
        now = time.time()
        if _AUDIO['busy']:
            return False
        if (_AUDIO['text']
                and now - _AUDIO['last_try'] < _AUDIO_REFRESH_EVERY):
            return False
        _AUDIO['busy'] = True
        _AUDIO['last_try'] = now

    changed = False
    try:
        text, base_url = _fetch_playlist_once(url)
        with _AUDIO_LOCK:
            stale = gen != _AUDIO['generation']
        if not stale:
            if base_url:
                _PROXY['audio_url'] = base_url
            changed = _audio_publish(text, base_url)
    except Exception as exc:
        with _AUDIO_LOCK:
            if gen == _AUDIO['generation']:
                _AUDIO['failures'] += 1
                failures = _AUDIO['failures']
            else:
                failures = 0
        if failures == 1 or (failures and failures % 20 == 0):
            logger.info('timstreams: playlist audio non aggiornata (%s)' % exc)
    finally:
        with _AUDIO_LOCK:
            if gen == _AUDIO['generation']:
                _AUDIO['busy'] = False
    return changed


def _audio_prime():
    """Primo riempimento della playlist audio, una volta per stream."""
    with _AUDIO_LOCK:
        if _AUDIO['text']:
            return _AUDIO['text'], _AUDIO['base_url']
        owner = not _AUDIO['priming']
        _AUDIO['priming'] = True
        primed = _AUDIO['primed']

    if not owner:
        primed.wait(_LIVE_PRIME_WAIT)
        with _AUDIO_LOCK:
            return _AUDIO['text'], _AUDIO['base_url']

    text = ''
    base_url = ''
    try:
        url = _PROXY.get('audio_url') or ''
        for attempt in range(_LIVE_PRIME_TRIES):
            if not url:
                break
            try:
                text, base_url = _fetch_playlist_once(url)
                break
            except Exception:
                if attempt + 1 < _LIVE_PRIME_TRIES:
                    time.sleep(1.0)
        if text:
            _audio_publish(text, base_url)
        with _AUDIO_LOCK:
            return _AUDIO['text'], _AUDIO['base_url']
    finally:
        with _AUDIO_LOCK:
            _AUDIO['priming'] = False
        primed.set()


def _audio_playlist():
    """Playlist audio per il player: subito dalla cache."""
    with _AUDIO_LOCK:
        _AUDIO['last_request'] = time.time()
    text, base_url = _audio_prime()
    if not text:
        raise IOError('playlist audio non disponibile')
    return text, base_url


def _ticket_reset():
    with _TICKET_LOCK:
        _TICKET['url'] = ''
        _TICKET['referer'] = ''


def _refresh_stream(gen=None):
    """Chiede un nuovo ticket e ne segue la playlist.

    Restituisce (testo, url) oppure None se il ticket non ha risposto. Non fa
    mai la risoluzione completa: quella resta a _full_resolve, perché costa
    molto di più e va usata solo quando serve davvero.

    Un errore di rete non invalida il ticket (i timeout del server sono
    frequenti e temporanei); lo si scarta solo se il server risponde 403/404
    oppure se il contenuto non è più decodificabile.
    """
    with _TICKET_LOCK:
        ticket = _TICKET['url']
        referer = _TICKET['referer']
    if not ticket:
        return None

    if gen is not None:
        with _LIVE_LOCK:
            if gen != _LIVE['generation']:
                return None

    try:
        response = _http_get(
            ticket,
            headers={'Referer': referer or (host + '/')},
            timeout=_TICKET_TIMEOUT,
            retries=0
        )
    except Exception:
        return None

    if response.status_code in (403, 404, 410):
        _ticket_reset()
        return None

    try:
        response.raise_for_status()
        master_url = _unpack_ticket(response.content, ticket)
    except Exception:
        _ticket_reset()
        return None

    try:
        media_url, text, master_info, audio_url = _extract_streams(
            master_url, referer or (host + '/')
        )
    except Exception:
        # Errore di rete o corpo temporaneamente non HLS: il ticket resta
        # valido per il prossimo tentativo (solo 403/404/410 lo invalidano).
        return None

    if not _is_media_playlist(text):
        return None

    if gen is not None:
        with _LIVE_LOCK:
            if gen != _LIVE['generation']:
                return None
    with _PROXY_LOCK:
        _PROXY['media_url'] = media_url
        if audio_url:
            _PROXY['master_info'] = master_info
            _PROXY['audio_url'] = audio_url
        elif not _PROXY.get('audio_url'):
            # Flusso senza rendition separata: aggiorna solo se non c'era.
            _PROXY['master_info'] = master_info
    return text, media_url


def _full_resolve(gen):
    """Risoluzione completa dalla pagina del player (lenta, ultima risorsa)."""
    with _REFRESH_LOCK:
        with _LIVE_LOCK:
            if gen != _LIVE['generation']:
                return None
        stream_page = _PROXY.get('stream_page') or ''
        if not stream_page:
            return None

        _RESOLVE_TLS.last = None
        _RESOLVE_TLS.defer = True
        try:
            media_url, referer, ticket = _resolve_stream(stream_page)
        finally:
            _RESOLVE_TLS.defer = False
        resolved = getattr(_RESOLVE_TLS, 'last', None)

        # Se nel frattempo è partito un altro canale, questo ticket non vale.
        with _LIVE_LOCK:
            if gen != _LIVE['generation']:
                return None
        with _TICKET_LOCK:
            _TICKET['url'] = ticket
            _TICKET['referer'] = referer or stream_page

        with _PROXY_LOCK:
            _PROXY['media_url'] = media_url
            _PROXY['referer'] = referer or _PROXY['referer']
            if resolved is not None:
                master_info = resolved['master_info']
                audio_url = resolved['audio_url']
                if audio_url:
                    _PROXY['master_info'] = master_info
                    _PROXY['audio_url'] = audio_url
                elif not _PROXY.get('audio_url'):
                    _PROXY['master_info'] = master_info

        # Il token cambia a ogni risoluzione anche quando la finestra servita è
        # la stessa: logghiamo solo se la playlist è realmente avanzata, così
        # un feed fermo non riempie kodi.log.
        result = _fetch_playlist_once(media_url)
        with _LIVE_LOCK:
            previous = _LIVE['sequence']
        entries = _playlist_entries(result[0], result[1])
        newest = entries[-1][0] if entries else -1
        if previous < 0 or newest > previous:
            logger.info('timstreams: URL stream aggiornato')
        return result


def _mark_full():
    with _LIVE_LOCK:
        _LIVE['last_full'] = time.time()


def _full_interval(retry):
    """Attesa fra due risoluzioni complete.

    Finché la finestra resta ferma si raddoppia (6 -> 12 -> 24 -> 48 s) fino
    al massimo: un feed bloccato lato provider non ha motivo di essere
    interrogato ogni sei secondi. Il contatore torna a zero appena la
    playlist avanza (vedi _live_publish).
    """
    try:
        retry = max(0, min(int(retry), 8))
    except (TypeError, ValueError):
        retry = 0
    return min(_LIVE_FULL_EVERY * (2 ** retry), _LIVE_FULL_BACKOFF)


def _full_resolve_worker(gen):
    """Risoluzione completa eseguita fuori dal thread di aggiornamento.

    La pagina del player può impiegare anche venti secondi quando il server è
    congestionato. Farla qui evita di bloccare i tentativi via ticket, che
    intanto possono ricominciare a funzionare da soli.
    """
    result = None
    error = None
    try:
        result = _full_resolve(gen)
    except Exception as exc:
        error = exc

    advanced = False
    if result is not None:
        text, base_url = result
        with _LIVE_LOCK:
            stale = gen != _LIVE['generation']
        if not stale:
            advanced = _live_publish(text, base_url)
            _refresh_audio()

    notice = False
    with _LIVE_LOCK:
        if gen == _LIVE['generation']:
            if error is not None:
                _LIVE['failures'] += 1
            if not advanced:
                # Qualunque tentativo che non porta una finestra nuova fa
                # crescere l'attesa, così un provider bloccato non viene
                # interrogato ogni pochi secondi.
                _LIVE['full_retry'] += 1
                retries = _LIVE['full_retry']
                now = time.time()
                stuck_for = now - (_LIVE['changed_at']
                                   or _LIVE['started_at'] or now)
                if (error is None and retries >= _LIVE_FROZEN_RETRIES
                        and not _LIVE['frozen_noticed']):
                    _LIVE['frozen_noticed'] = True
                    notice = True
            _LIVE['full_busy'] = False

    if error is not None:
        logger.info('timstreams: risoluzione completa non riuscita (%s)' % error)
    if notice:
        # Un solo avviso per stream: da qui in poi si continua a interrogare
        # il provider a bassa frequenza e la riproduzione riparte da sola
        # quando sblocca il feed.
        logger.info(
            'timstreams: flusso fermo lato provider '
            '(finestra ferma da %.0f s, ritentativi ogni %.0f s)'
            % (stuck_for, _full_interval(retries))
        )


def _start_full_resolve(gen):
    """Avvia la risoluzione completa se non ce n'è già una in corso."""
    with _LIVE_LOCK:
        if _LIVE['full_busy']:
            return False
        _LIVE['full_busy'] = True
    thread = threading.Thread(target=_full_resolve_worker, args=(gen,))
    thread.daemon = True
    thread.start()
    return True


def _live_update():
    """Un tentativo di aggiornamento, eseguito in background.

    Il player non aspetta mai la rete: se il ticket non risponde si continua
    a servire la playlist precedente. Le finestre si sovrappongono, quindi
    basta chiedere un ticket nuovo ogni pochi secondi per non restare a secco.
    """
    with _LIVE_LOCK:
        if _LIVE['busy']:
            return
        now = time.time()
        if now - _LIVE['last_try'] < _LIVE_REFRESH_EVERY:
            return
        _LIVE['busy'] = True
        _LIVE['last_try'] = now
        gen = _LIVE['generation']
        stale_for = now - (_LIVE['changed_at'] or _LIVE['started_at'] or now)
        can_full = (now - _LIVE['last_full'] >=
                    _full_interval(_LIVE['full_retry']))

    try:
        result = _refresh_stream(gen)

        with _TICKET_LOCK:
            ticket_gone = not _TICKET['url']
        # La pagina costa circa un secondo quando il server risponde, ma resta
        # l'ultima risorsa: la si tenta quando il ticket è sparito oppure
        # quando la finestra è ferma da metà della sua durata.
        allow_full = can_full and (
            ticket_gone or stale_for >= _live_stale_limit()
        )

        if result is None:
            if allow_full:
                _mark_full()
                _start_full_resolve(gen)
            raise IOError('playlist non disponibile')

        text, base_url = result
        entries = _playlist_entries(text, base_url)
        newest = entries[-1][0] if entries else -1
        with _LIVE_LOCK:
            if newest >= 0:
                unchanged = newest <= _LIVE['sequence']
            else:
                unchanged = text == _LIVE['text']

        # Il ticket risponde ma continua a servire la stessa fotografia:
        # senza una sessione nuova il player resterebbe fermo.
        if unchanged and allow_full:
            _mark_full()
            _start_full_resolve(gen)

        with _LIVE_LOCK:
            stale = gen != _LIVE['generation']
        if not stale:
            _live_publish(text, base_url)
            _refresh_audio()

    except Exception as exc:
        with _LIVE_LOCK:
            if gen == _LIVE['generation']:
                _LIVE['failures'] += 1
                failures = _LIVE['failures']
            else:
                failures = 0
        # Durante un blackout il tentativo si ripete: logghiamo solo il primo
        # errore e poi ogni tanto, per non riempire kodi.log.
        if failures == 1 or (failures and failures % 20 == 0):
            logger.info('timstreams: playlist non aggiornata (%s)' % exc)
    finally:
        with _LIVE_LOCK:
            if gen == _LIVE['generation']:
                _LIVE['busy'] = False


def _live_updater(gen):
    """Tiene aggiornata la playlist finché il player continua a richiederla."""
    while True:
        with _LIVE_LOCK:
            if gen != _LIVE['generation']:
                return
            idle = time.time() - _LIVE['last_request']
        if idle > _LIVE_IDLE:
            return
        _live_update()
        time.sleep(_LIVE_INTERVAL)


def _ensure_live_updater():
    with _LIVE_LOCK:
        gen = _LIVE['generation']
        thread = _LIVE.get('thread')
        if (thread is not None and thread.is_alive()
                and _LIVE.get('thread_gen') == gen):
            return
        thread = threading.Thread(target=_live_updater, args=(gen,))
        thread.daemon = True
        _LIVE['thread'] = thread
        _LIVE['thread_gen'] = gen
    thread.start()


def _live_prime():
    """Primo riempimento della playlist, una volta per stream.

    Gli altri chiamanti aspettano l'evento invece di duplicare la richiesta.
    """
    with _LIVE_LOCK:
        if _LIVE['text']:
            return _LIVE['text'], _LIVE['base_url']
        owner = not _LIVE['priming']
        _LIVE['priming'] = True
        primed = _LIVE['primed']

    if not owner:
        primed.wait(_LIVE_PRIME_WAIT)
        with _LIVE_LOCK:
            return _LIVE['text'], _LIVE['base_url']

    text = ''
    base_url = ''
    try:
        url = _PROXY.get('media_url') or ''
        for attempt in range(_LIVE_PRIME_TRIES):
            try:
                text, base_url = _fetch_playlist_once(url)
                break
            except Exception:
                if attempt + 1 < _LIVE_PRIME_TRIES:
                    time.sleep(1.0)
        if not text:
            # L'URL iniziale non risponde: proviamo il ticket, poi la pagina.
            result = _refresh_stream()
            if result is None:
                with _LIVE_LOCK:
                    gen = _LIVE['generation']
                result = _full_resolve(gen)
            if result is not None:
                text, base_url = result
        if text:
            _live_publish(text, base_url)
        with _LIVE_LOCK:
            return _LIVE['text'], _LIVE['base_url']
    finally:
        with _LIVE_LOCK:
            _LIVE['priming'] = False
        primed.set()


def _live_playlist():
    """Playlist per il player: subito dalla cache, refresh in background."""
    with _LIVE_LOCK:
        _LIVE['last_request'] = time.time()
    _ensure_live_updater()

    text, base_url = _live_prime()
    if not text:
        raise IOError('playlist non disponibile')
    return text, base_url


# ------------------------------------------------------------
# Diagnostico di banda (condiviso con StreamCorner e DaddyLive)
# ------------------------------------------------------------
# Il calcolo, gli avvisi e il popup con bitrate/qualita' stanno in
# core/bandwidth.py. Qui restano il lookup della durata dei segmenti e gli
# alias usati dai test e dal resto del canale.

_BW_LOCK = bandwidth._LOCK
_BW_SAMPLES = bandwidth._SAMPLES
_BW = bandwidth._STATE


def _bandwidth_reset():
    bandwidth.reset('timstreams')


def _segment_duration(url):
    """Durata dichiarata del segmento, per confrontare byte e secondi."""
    with _LIVE_LOCK:
        for _seq, duration, segment_url in _LIVE['segments']:
            if segment_url == url:
                return duration
    return 0.0


def _bandwidth_sample(url, size, elapsed):
    """Registra un download reale; il diagnostico condiviso decide se avvisare."""
    duration = _segment_duration(url)
    if duration <= 0:
        return
    bandwidth.sample(size, elapsed, duration)


def _decode_and_learn(data):
    """Decodifica il segmento e ne ricava la qualita' video quando possibile."""
    segment = decode_segment(data)
    bandwidth.learn_segment(segment)
    return segment


def _download_raw_segment(url):
    # Connessione breve e lettura generosa: la lettura è per singolo chunk,
    # quindi una linea lenta ma stabile non viene interrotta, mentre un CDN
    # bloccato non tiene in attesa il player per 50 secondi (25 + retry).
    # In caso di errore il player (o il prossimo aggiornamento) riprova.
    started = time.time()
    response = _http_get(url, timeout=(5, 20), retries=0)
    response.raise_for_status()
    data = response.content
    _bandwidth_sample(url, len(data), time.time() - started)
    return data


# Cache e precaricamento sono in core/hlsproxy.py: qui restano solo il
# download e la decodifica dei segmenti. in_window protegge i segmenti ancora
# elencati nella playlist locale dallo sfratto (il player legge in ritardo).
_segments = hlsproxy.SegmentCache(
    download=_download_raw_segment,
    decode=_decode_and_learn,
    in_window=lambda url: url in _LIVE_URLS,
    name='timstreams'
)


def _download_audio_segment(url):
    """Scarica un segmento della rendition audio separata (ADTS)."""
    response = _http_get(url, timeout=(5, 20), retries=0)
    response.raise_for_status()
    return response.content


# L'audio separato non passa dal decodificatore TS e non entra nel
# diagnostico di banda del video: basta cache e precaricamento.
_audio_segments = hlsproxy.SegmentCache(
    download=_download_audio_segment,
    decode=None,
    in_window=lambda url: url in _AUDIO_URLS,
    name='timstreams-audio'
)


def _warm_up_stream():
    """Prepara in anticipo la playlist e i primi segmenti.

    Tra la risoluzione dell'URL e l'apertura del player Kodi impiega circa un
    secondo: lo sfruttiamo per riempire la cache, così il primo segmento è già
    pronto (o quasi) quando inputstream.adaptive lo chiede. Su Firestick e
    Raspberry questo toglie un'attesa iniziale di uno o due secondi.
    """
    def run():
        try:
            text, base_url = _live_prime()
            _segments.prefetch(_playlist_segments(text, base_url))
            if _PROXY.get('audio_url'):
                atext, abase = _audio_prime()
                if atext:
                    _audio_segments.prefetch(_playlist_segments(atext, abase))
        except Exception as exc:
            logger.info('timstreams: precaricamento non riuscito (%s)' % exc)

    thread = threading.Thread(target=run)
    thread.daemon = True
    thread.start()


def _local_audio_tag(line):
    """Tag EXT-X-MEDIA audio con URI relativo alla playlist audio locale."""
    tag = re.sub(r'URI="[^"]*"', 'URI="audio.m3u8"', line, count=1)
    if 'DEFAULT=' in tag:
        tag = re.sub(r'DEFAULT=(YES|NO)', 'DEFAULT=YES', tag)
    else:
        tag = tag.replace('#EXT-X-MEDIA:', '#EXT-X-MEDIA:DEFAULT=YES,', 1)
    return tag


def _build_master_playlist(info, video_text):
    """Master locale con video e audio separati (URI relativi al proxy).

    Il player risolve gli URI rispetto all'URL del master
    (/p/<sid>/playlist.m3u8), quindi 'video.m3u8' e 'audio.m3u8' diventano
    le due playlist figlie servite dallo stesso proxy.
    """
    variant = info.get('variant_line') or '#EXT-X-STREAM-INF:BANDWIDTH=1'
    audio = info.get('audio_line') or ''
    lines = ['#EXTM3U']
    for line in (video_text or '').splitlines():
        stripped = line.strip()
        if (stripped.startswith('#EXT-X-VERSION')
                or stripped == '#EXT-X-INDEPENDENT-SEGMENTS'):
            if stripped not in lines:
                lines.append(stripped)
    if len(lines) == 1:
        lines.append('#EXT-X-VERSION:4')
    if audio:
        attrs = _tag_attributes(audio)
        group = attrs.get('GROUP-ID', '')
        if group and not re.search(r'(?:^|[,:])AUDIO="', variant):
            variant = variant + ',AUDIO="%s"' % group
        lines.append(_local_audio_tag(audio))
    lines.append(variant)
    lines.append('video.m3u8')
    return '\n'.join(lines) + '\n'


class _LiveBackend(object):
    """Collega il proxy generico di core/hlsproxy.py alle funzioni del canale."""

    name = 'timstreams'

    def playlist(self, upstream):
        if upstream:
            return _fetch_playlist_once(upstream)
        with _PROXY_LOCK:
            info = dict(_PROXY.get('master_info') or {})
            audio_url = _PROXY.get('audio_url') or ''
        if (audio_url and info.get('variant_line')
                and info.get('audio_line')):
            # Master già composto in locale: base_url vuota dice al proxy di
            # servirlo senza riscrittura.
            text, _base_url = _live_playlist()
            if not text:
                raise IOError('playlist non disponibile')
            return _build_master_playlist(info, text), ''
        # Cache locale: risposta immediata, aggiornamento in background.
        return _live_playlist()

    def stream_playlist(self, kind):
        if kind == 'audio':
            return _audio_playlist()
        return _live_playlist()

    def segment(self, url):
        return _segments.get(url)

    def audio_segment(self, url):
        return _audio_segments.get(url)

    def resource(self, url):
        response = _http_get(url)
        response.raise_for_status()
        data = response.content
        content_type = str(response.headers.get('Content-Type')
                           or 'application/octet-stream')
        return data, content_type


_proxy = hlsproxy.Proxy('timstreams', _LiveBackend())


def _start_proxy(media_url, stream_page, source_url='', ticket_url='',
                 announce=False):
    global _LIVE_URLS, _AUDIO_URLS

    # Ogni riproduzione è una sessione: il diagnostico di banda riparte da zero.
    # announce attiva il popup informativo del sorgente (solo a riproduzione
    # avviata davvero, non nei test che montano il proxy da soli).
    bandwidth.start_session('timstreams', announce=announce)

    with _PROXY_LOCK:
        _PROXY['media_url'] = media_url
        _PROXY['stream_page'] = source_url or stream_page
        _PROXY['referer'] = stream_page or (host + '/')

        _segments.clear()
        _audio_segments.clear()

        with _TICKET_LOCK:
            _TICKET['url'] = ticket_url or ''
            _TICKET['referer'] = stream_page or (host + '/')

        now = time.time()
        with _LIVE_LOCK:
            old_primed = _LIVE.get('primed')
            _LIVE['text'] = ''
            _LIVE['base_url'] = ''
            _LIVE['sequence'] = -1
            _LIVE['segments'] = []
            _LIVE['emit_last'] = -1
            _LIVE['fetched_at'] = 0.0
            _LIVE['changed_at'] = now
            _LIVE['last_try'] = now
            _LIVE['last_request'] = now
            _LIVE['started_at'] = now
            _LIVE['failures'] = 0
            _LIVE['busy'] = False
            _LIVE['full_busy'] = False
            _LIVE['priming'] = False
            _LIVE['target'] = 4.0
            _LIVE['primed'] = threading.Event()
            _LIVE['last_full'] = 0.0
            _LIVE['full_retry'] = 0
            _LIVE['frozen_noticed'] = False
            _LIVE['generation'] += 1
            _LIVE_URLS = set()

        with _AUDIO_LOCK:
            old_audio_primed = _AUDIO.get('primed')
            _AUDIO['text'] = ''
            _AUDIO['base_url'] = ''
            _AUDIO['sequence'] = -1
            _AUDIO['segments'] = []
            _AUDIO['emit_last'] = -1
            _AUDIO['fetched_at'] = 0.0
            _AUDIO['last_try'] = 0.0
            _AUDIO['last_request'] = now
            _AUDIO['failures'] = 0
            _AUDIO['busy'] = False
            _AUDIO['priming'] = False
            _AUDIO['target'] = 4.0
            _AUDIO['primed'] = threading.Event()
            _AUDIO['generation'] += 1
            _AUDIO_URLS = set()

        if old_primed is not None:
            # Sblocca chi stava aspettando il primo riempimento del canale
            # precedente: il suo evento non verrebbe mai impostato.
            old_primed.set()
        if old_audio_primed is not None:
            old_audio_primed.set()

        _ensure_live_updater()
        logger.info('timstreams: decodifica PNG con %s' % pngsegment.backend())

    return _proxy.start()


# ============================================================
# Play
# ============================================================

def play_stream(item, stream_url):
    """Risolve e avvia la riproduzione di un flusso TimStreams.

    Restituisce il risultato di support.server. È l'API pubblica usata anche
    da altri canali (es. DaddyLive) che espongono flussi di questo provider.
    """
    media_url, stream_page, ticket_url = _resolve_stream(stream_url)
    port, sid = _start_proxy(media_url, stream_page, stream_url, ticket_url,
                             announce=True)
    _warm_up_stream()
    local_url = 'http://127.0.0.1:%d/p/%s/playlist.m3u8' % (port, sid)
    logger.info('timstreams: riproduzione da %s' % local_url)

    play_item = item.clone(
        server='directo',
        url=local_url,
        manifest='hls',
        action='play',
        referer=stream_page,
        title=item.title,
        live=True
    )

    return support.server(
        play_item, itemlist=[play_item],
        Download=False, Videolibrary=False, CheckLinks=False
    )


def findvideos(item):
    logger.debug()

    stream_url = item.url
    if not stream_url:
        logger.error('timstreams: URL stream vuoto')
        return []

    try:
        return play_stream(item, stream_url)
    except Exception as exc:
        logger.error('timstreams: estrazione non riuscita (%s)' % exc)
        # Non è un player TimStreams: lasciamo risolvere l'URL ai resolver
        # già presenti nell'addon (es. Voe per i replay).
        fallback = item.clone(url=stream_url, action='play', server='')
        return support.server(
            fallback, itemlist=[fallback],
            Download=False, Videolibrary=False
        )
