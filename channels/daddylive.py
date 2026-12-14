# -*- coding: utf-8 -*-
# ------------------------------------------------------------
# Canale per DaddyLive - canali 24/7
# ------------------------------------------------------------
#
# Due sezioni:
#  - canali 24/7 di https://thedaddy.li/24-7-channels.php;
#  - eventi live del giorno, letti dal calendario della home, più gli eventi
#    PPV in evidenza dello slider. Il calendario è HTML puro, senza API JSON:
#    i vari /schedule-api.php?source=... restituiscono al più un frammento
#    HTML con la stessa struttura, spesso vuoto.
#
# Ogni evento espone i canali che lo trasmettono come link /watch.php?id=<id>;
# sono gli stessi id dei canali 24/7, quindi la risoluzione è identica.
#
# La risoluzione dei flussi usa, in ordine:
#
#  1. TimStreams: il canale viene cercato per nome nel suo catalogo (API
#     /api/channels) e risolto sulla pagina prodigyliquise.ddns.net; in
#     alternativa si segue l'iframe del widget /plus/ di DaddyLive, che punta
#     allo stesso provider. La riproduzione usa l'API pubblica di channels/
#     timstreams.py e il proxy condiviso di core/hlsproxy.py (finestra live,
#     ticket e segmenti PNG).
#  2. xstream.st come ultimo tentativo: /watch/stream-<id>.php espone 5
#     playlist candyshop senza il widget Turnstile di dembed (usato invece da
#     /stream/, /hub/ e altre varianti). I segmenti candyshop sono normali
#     MPEG-TS (a volte con estensione .js) e non richiedono Referer.
#
# Per xstream il proxy locale (core/hlsproxy.py) serve playlist e segmenti:
# candyshop rifiuta con 403 qualunque richiesta che contenga un header
# Referer, e il player ne invia sempre uno.

import json
import re
import threading
import time
import unicodedata
from concurrent import futures
from datetime import datetime, timedelta, timezone
from html import unescape as html_unescape
from urllib.parse import urljoin, urlparse

from core import hlsproxy, support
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
SCHEDULE_URL = host + '/index.php'
PLAYER_URL = host + '/watch/stream-%s.php'
XSTREAM_URL = 'https://xstream.st/dady.php?stream=DADY%s'

# Domini che non portano a un flusso riproducibile da questo canale. Le
# playlist di xstream/candyshop vengono firmate ma rispondono 403 al player,
# mentre i provider plus elencati restituiscono pagine "shopping" o host
# spenti/bloccati. Vengono rifiutati prima di tentare la risoluzione, così il
# canale passa subito al provider successivo senza mostrare una sorgente che
# poi fallisce.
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
)


def _host_in(url, hosts=None):
    """True se l'host dell'URL è (o è sottodominio di) uno della lista."""
    try:
        host = urlparse(url).netloc.lower().split('@')[-1].split(':')[0]
    except Exception:
        return False
    return any(host == bad or host.endswith('.' + bad)
               for bad in (hosts or _UNSUPPORTED_HOSTS))

# TimStreams pubblica i suoi canali su prodigyliquise.ddns.net/<slug>: la
# pagina contiene un <meta name="tk"> che permette di decodificare il ticket
# e ottenere la playlist HLS vera e propria. È l'unico provider risultato
# attivo quando xstream/candyshop e i widget Turnstile non rispondono più.
TIMSTREAMS_HOST = 'https://tim-streams.com'
TIMSTREAMS_BACKUP = 'https://timstreams.co.rw'
TIMS_PLAYER_HOST = 'prodigyliquise.ddns.net'
_PLUS_URL = host + '/plus/stream-%s.php'

# Un nome canale può comparire più volte nel catalogo TimStreams: in quel
# caso non lo usiamo, per non rischiare di riprodurre il canale sbagliato.
_TIMS_TTL = 3 * 3600
_TIMS_LOCK = threading.Lock()
_TIMS_CACHE = {'time': 0.0, 'by_name': {}}

_NAME_NOISE_RE = re.compile(
    r'\b(?:usa|uk|us|italia|italy|de|germany|france|fr|pl|poland|portugal|'
    r'pt|spain|es|mena|hd|fhd|uhd|4k|live|ca|canada)\b',
    re.I)
_NAME_PLUS_RE = re.compile(r'(\bplus\b\s*)+', re.I)
_RANDOM_SLUG_RE = re.compile(r'^[a-z0-9]{6,10}-\d+$', re.I)
BROWSER_UA = (
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64) '
    'AppleWebKit/537.36 (KHTML, like Gecko) '
    'Chrome/120.0.0.0 Safari/537.36'
)

_LIST_TTL = 3 * 3600
_LIST_LOCK = threading.Lock()
_LIST_CACHE = {'time': 0.0, 'channels': [], 'letters': []}

# Il calendario cambia durante la giornata: cache breve.
_SCHEDULE_TTL = 5 * 60
_SCHEDULE_LOCK = threading.Lock()
_SCHEDULE_CACHE = {'time': 0.0, 'events': [], 'sports': [], 'featured': []}

_CARD_RE = re.compile(r'<a\s+class="card"(.*?)</a>', re.S | re.I)
_ID_RE = re.compile(r'href="[^"]*?/watch\.php\?id=(\d+)"', re.I)
_TITLE_RE = re.compile(r'class="card__title"[^>]*>(.*?)</div>', re.S | re.I)
_ATTR_TITLE_RE = re.compile(r'data-title="([^"]*)"', re.I)
_FIRST_RE = re.compile(r'data-first="([^"]*)"', re.I)
_TAG_RE = re.compile(r'<[^>]+>')

# Calendario eventi: dayTitle, categorie (catHeader) ed eventi con i relativi
# canali. Gli eventi sono div annidati, quindi li isoliamo con un lookahead
# sul token successivo invece di provare a bilanciare i tag.
_SCHEDULE_TOKEN_RE = re.compile(
    r'<div class="schedule__dayTitle"[^>]*>(?P<day>.*?)</div>'
    r'|<div class="schedule__catHeader"[^>]*>.*?'
    r'<div class="card__meta"[^>]*>(?P<category>.*?)</div>'
    r'|<div class="schedule__event">(?P<event>.*?)'
    r'(?=<div class="schedule__event">|<div class="schedule__catHeader"'
    r'|<div class="schedule__dayTitle"|</section>|\Z)',
    re.S | re.I
)
_EVENT_TIME_RE = re.compile(
    r'class="schedule__time"[^>]*data-time="([^"]*)"', re.I)
_EVENT_TITLE_RE = re.compile(
    r'class="schedule__eventTitle"[^>]*>(.*?)</span>', re.S | re.I)
_EVENT_ATTR_RE = re.compile(
    r'class="schedule__eventHeader"[^>]*data-title="([^"]*)"', re.S | re.I)
_CHANNEL_LINK_RE = re.compile(
    r'<a[^>]*href="[^"]*?watch\.php\?id=(\d+)"[^>]*>(.*?)</a>', re.S | re.I)
_CHANNEL_TITLE_RE = re.compile(r'title="([^"]*)"', re.I)
_CLOCK_SUFFIX_RE = re.compile(r'\s*\d{1,2}:\d{2}\s*$')

# Il calendario riporta solo l'ora di inizio (UK/GMT), non quella di fine.
# Per mostrare gli eventi davvero in corso stimiamo la durata dalla categoria:
# terminata la finestra l'evento sparisce, quindi niente partite di stamattina
# o incontri che iniziano stasera.
_EVENT_DAY_RE = re.compile(
    r'(\d{1,2})(?:st|nd|rd|th)?\s+([A-Za-z]{3,9})\s+(\d{4})')
_EVENT_MONTHS = {
    'jan': 1, 'feb': 2, 'mar': 3, 'apr': 4, 'may': 5, 'jun': 6,
    'jul': 7, 'aug': 8, 'sep': 9, 'oct': 10, 'nov': 11, 'dec': 12,
}
_LIVE_MINUTES = (
    ('tv show', 60),
    ('cricket', 300),
    ('golf', 300),
    ('cycling', 240),
    ('nfl', 210),
    ('am. football', 210),
    ('baseball', 210),
    ('soccer', 120),
    ('futsal', 120),
    ('premiership', 120),
    ('championship', 120),
    ('tennis', 180),
    ('basketball', 150),
    ('ice hockey', 150),
    ('volleyball', 120),
    ('handball', 120),
    ('rugby', 120),
    ('mma', 180),
    ('wrestling', 180),
    ('boxing', 180),
    ('darts', 180),
    ('athletics', 120),
    ('badminton', 120),
    ('squash', 120),
    ('lacrosse', 120),
    ('gaa', 120),
    ('floorball', 120),
    ('horse racing', 180),
    ('equestrian', 180),
    ('sailing', 180),
    ('ski', 120),
    ('biathlon', 120),
    ('cross country', 120),
    ('winter sports', 120),
    ('ice skating', 180),
    ('water sports', 180),
)
_DEFAULT_LIVE_MINUTES = 150


def _last_sunday(year, month):
    day = 31
    while day > 0:
        try:
            value = datetime(year, month, day)
        except ValueError:
            day -= 1
            continue
        if value.weekday() == 6:
            return day
        day -= 1
    return 31


def _uk_bst(value):
    """True se l'ora locale UK indicata cade nell'ora legale britannica."""
    bst_start = datetime(value.year, 3, _last_sunday(value.year, 3), 2, 0)
    bst_end = datetime(value.year, 10, _last_sunday(value.year, 10), 2, 0)
    return bst_start <= value < bst_end


def _uk_now(now=None):
    """Ora corrente nel Regno Unito, senza dipendere dal fuso del dispositivo.

    Il calendario DaddyLive usa l'ora UK: GMT in inverno e BST (UTC+1) da
    fine marzo a fine ottobre. ZoneInfo non e' sempre disponibile in Kodi,
    quindi l'offset viene calcolato con le regole europee.
    """
    now = now or datetime.utcnow()
    bst_start = datetime(now.year, 3, _last_sunday(now.year, 3), 1, 0)
    bst_end = datetime(now.year, 10, _last_sunday(now.year, 10), 1, 0)
    if bst_start <= now < bst_end:
        now += timedelta(hours=1)
    return now


def _event_minutes(value):
    match = re.match(r'^\s*(\d{1,2}):(\d{2})', str(value or ''))
    if not match:
        return None
    hours, minutes = int(match.group(1)), int(match.group(2))
    if hours > 23 or minutes > 59:
        return None
    return hours * 60 + minutes


def _event_day(value):
    match = _EVENT_DAY_RE.search(value or '')
    if not match:
        return None
    month = _EVENT_MONTHS.get(match.group(2)[:3].lower())
    if not month:
        return None
    try:
        return datetime(int(match.group(3)), month, int(match.group(1))).date()
    except ValueError:
        return None


def _live_minutes(category):
    category = (category or '').lower()
    for keyword, minutes in _LIVE_MINUTES:
        if keyword in category:
            return minutes
    return _DEFAULT_LIVE_MINUTES


def _event_live(event, now=None):
    """True se l'evento e' iniziato e non ha ancora superato la sua finestra."""
    now = now or _uk_now()
    day = _event_day(event.get('day'))
    if day is not None and day != now.date():
        return False
    start = _event_minutes(event.get('time'))
    if start is None:
        return False
    started = now.replace(hour=start // 60, minute=start % 60,
                          second=0, microsecond=0)
    elapsed = (now - started).total_seconds() / 60.0
    return 0 <= elapsed < _live_minutes(event.get('category'))


def _event_local(event):
    """Orario dell'evento nel fuso orario del dispositivo."""
    start = _event_minutes(event.get('time'))
    if start is None:
        return None
    day = _event_day(event.get('day'))
    if day is None:
        day = _uk_now().date()
    uk_time = datetime(day.year, day.month, day.day,
                       start // 60, start % 60)
    if _uk_bst(uk_time):
        uk_time -= timedelta(hours=1)
    return uk_time.replace(tzinfo=timezone.utc).astimezone()


# Eventi in evidenza (slider della home): puntano a /stream/stream-<id>.php,
# ossia la variante PPV. Anche questi id rispondono su xstream come DADY<id>.
_FEATURED_RE = re.compile(
    r'<a class="upcoming-card" href="/stream/stream-(\d+)\.php"[^>]*>'
    r'(.*?)</a>', re.S | re.I)
_FEATURED_TITLE_RE = re.compile(
    r'class="upcoming-card__title"[^>]*>(.*?)</div>', re.S | re.I)
_FEATURED_IMG_RE = re.compile(r'<img[^>]*src="([^"]+)"', re.I)
_FEATURED_ALT_RE = re.compile(r'<img[^>]*alt="([^"]*)"', re.I)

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
# Calendario eventi live
# ============================================================

def _parse_schedule(html):
    """Estrae dal calendario della home gli eventi con i relativi canali."""
    events = []
    sports = []
    seen_events = set()
    day = ''
    category = ''

    for match in _SCHEDULE_TOKEN_RE.finditer(html or ''):
        if match.group('day') is not None:
            day = _clean_text(match.group('day'))
            continue
        if match.group('category') is not None:
            category = _clean_text(match.group('category'))
            if category and category not in sports:
                sports.append(category)
            continue

        block = match.group('event') or ''
        channels = []
        seen_ids = set()
        for link in _CHANNEL_LINK_RE.finditer(block):
            channel_id = link.group(1)
            if channel_id in seen_ids:
                continue
            seen_ids.add(channel_id)
            match_name = _CHANNEL_TITLE_RE.search(link.group(0))
            name = _clean_text(match_name.group(1) if match_name else '')
            if not name:
                name = _clean_text(link.group(2))
            if not name:
                name = 'Canale %s' % channel_id
            channels.append({'id': channel_id, 'name': name})

        # Senza canali l'evento non è riproducibile: lo saltiamo.
        if not channels:
            continue

        match_time = _EVENT_TIME_RE.search(block)
        start = (match_time.group(1) if match_time else '').strip()

        match_title = _EVENT_TITLE_RE.search(block)
        title = _clean_text(match_title.group(1) if match_title else '')
        if not title:
            match_attr = _EVENT_ATTR_RE.search(block)
            title = _clean_text(match_attr.group(1) if match_attr else '')
            # Il data-title termina con l'orario di inizio.
            title = _CLOCK_SUFFIX_RE.sub('', title)
        if not title:
            title = 'Evento %s' % (start or '')

        key = (start, title.lower(),
               tuple(sorted(channel['id'] for channel in channels)))
        if key in seen_events:
            continue
        seen_events.add(key)

        events.append({
            'day': day,
            'category': category,
            'time': start,
            'title': title,
            'channels': channels
        })

    events.sort(key=lambda event: (event['time'] or '99:99',
                                   event['title'].lower()))
    return events, sports


def _parse_featured(html):
    """Eventi PPV in evidenza dallo slider della home."""
    featured = []
    seen = set()

    for match in _FEATURED_RE.finditer(html or ''):
        channel_id = match.group(1)
        if channel_id in seen:
            continue

        block = match.group(2) or ''
        match_title = _FEATURED_TITLE_RE.search(block)
        title = _clean_text(match_title.group(1) if match_title else '')
        if not title:
            match_alt = _FEATURED_ALT_RE.search(block)
            title = _clean_text(match_alt.group(1) if match_alt else '')
        if not title:
            title = 'Evento %s' % channel_id

        match_img = _FEATURED_IMG_RE.search(block)
        thumbnail = match_img.group(1) if match_img else ''

        seen.add(channel_id)
        featured.append({
            'id': channel_id,
            'title': title,
            'thumbnail': thumbnail
        })

    return featured


def _fetch_schedule(force=False):
    now = time.time()
    with _SCHEDULE_LOCK:
        cached = _SCHEDULE_CACHE['events']
        if (not force and cached
                and now - _SCHEDULE_CACHE['time'] < _SCHEDULE_TTL):
            return (cached, _SCHEDULE_CACHE['sports'],
                    _SCHEDULE_CACHE['featured'])

        try:
            response = _http_get(SCHEDULE_URL, timeout=(6, 20))
            response.raise_for_status()
            events, sports = _parse_schedule(response.text)
            featured = _parse_featured(response.text)
        except Exception as exc:
            if cached:
                logger.info('daddylive: calendario non aggiornato, uso la cache (%s)'
                            % exc)
                return (cached, _SCHEDULE_CACHE['sports'],
                        _SCHEDULE_CACHE['featured'])
            raise

        if not events:
            if cached:
                logger.info('daddylive: calendario vuoto, uso la cache')
                return (cached, _SCHEDULE_CACHE['sports'],
                        _SCHEDULE_CACHE['featured'])
            raise IOError('nessun evento nel calendario')

        _SCHEDULE_CACHE['time'] = now
        _SCHEDULE_CACHE['events'] = events
        _SCHEDULE_CACHE['sports'] = sports
        _SCHEDULE_CACHE['featured'] = featured
        logger.info('daddylive: %d eventi live caricati' % len(events))
        return events, sports, featured


def _event_item(item, event):
    site_start = event.get('time') or '--:--'
    local = _event_local(event)
    start = local.strftime('%H:%M') if local is not None else site_start
    title = '[%s] %s' % (start, event.get('title') or 'Evento')

    names = [channel.get('name') for channel in event.get('channels') or []]
    lines = ['[B]%s[/B]' % start]
    if local is not None:
        lines.append(local.strftime('%A %d %b %Y'))
    elif event.get('day'):
        lines.append(event['day'])
    if event.get('category'):
        lines.append('Sport: %s' % event['category'])
    if names:
        lines.append('Canali: %s' % ', '.join(names))
    if local is not None:
        lines.append('Orario locale')
    else:
        lines.append('Orari del sito: UK')

    return item.clone(
        title=title,
        fulltitle=title,
        plot='\n'.join(lines),
        channels=event.get('channels') or [],
        event_title=event.get('title') or '',
        event_time=start,
        event_time_uk=site_start,
        sport=event.get('category') or '',
        day=event.get('day') or '',
        action='event',
        kind='event'
    )


# ============================================================
# Menu
# ============================================================

@support.menu
def mainlist(item):
    top = [
        ('Eventi live di oggi', ['', 'events']),
        ('Eventi in evidenza (PPV)', ['', 'featured']),
        ('Eventi per sport', ['', 'sports']),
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

    words = [word for word in re.split(r'\s+', query) if word]
    itemlist = []

    # Eventi live: corrispondenza su titolo e sport.
    try:
        all_events, _sports, _featured = _fetch_schedule()
    except Exception as exc:
        logger.info('daddylive: calendario non disponibile per la ricerca (%s)'
                    % exc)
        all_events = []
    for event in all_events:
        haystack = ('%s %s' % (event.get('title', ''),
                               event.get('category', ''))).lower()
        if all(word in haystack for word in words):
            itemlist.append(_event_item(item, event))

    # Canali 24/7: corrispondenza su titolo e nome esteso.
    try:
        all_channels, _groups = _fetch_channels()
    except Exception as exc:
        logger.error('daddylive: ricerca canali non disponibile (%s)' % exc)
        all_channels = []
    for channel in all_channels:
        if all(word in channel.get('search', '') for word in words):
            itemlist.append(_channel_item(item, channel))

    return itemlist


def featured(item):
    logger.debug()
    try:
        _events, _sports, featured_list = _fetch_schedule()
    except Exception as exc:
        logger.error('daddylive: eventi in evidenza non disponibili (%s)' % exc)
        platformtools.dialog_ok('DaddyLive',
                                'Eventi in evidenza non disponibili. Riprova più tardi.')
        return []

    if not featured_list:
        platformtools.dialog_ok('DaddyLive',
                                'Nessun evento in evidenza al momento.')
        return []

    itemlist = []
    for event in featured_list:
        title = event.get('title') or ('Evento %s' % event.get('id'))
        itemlist.append(item.clone(
            title=title,
            fulltitle=title,
            plot='Evento in evidenza DaddyLive (PPV)\nStream ID: %s'
                 % event.get('id'),
            thumbnail=event.get('thumbnail') or '',
            item_id=event.get('id') or '',
            channel_name=title,
            action='findvideos',
            kind='event'
        ))
    return itemlist


def events(item):
    logger.debug()
    sport = item.__dict__.get('sport') or ''
    try:
        all_events, _sports, _featured = _fetch_schedule()
    except Exception as exc:
        logger.error('daddylive: calendario non disponibile (%s)' % exc)
        platformtools.dialog_ok('DaddyLive',
                                'Calendario eventi non disponibile. Riprova più tardi.')
        return []

    now = _uk_now()
    selected = [event for event in all_events
                if (not sport or event.get('category') == sport)
                and _event_live(event, now)]
    if not selected:
        platformtools.dialog_ok('DaddyLive',
                                'Nessun evento live in questo momento.')
        return []
    return [_event_item(item, event) for event in selected]


def sports(item):
    logger.debug()
    try:
        all_events, sports_list, _featured = _fetch_schedule()
    except Exception as exc:
        logger.error('daddylive: calendario non disponibile (%s)' % exc)
        platformtools.dialog_ok('DaddyLive',
                                'Calendario eventi non disponibile. Riprova più tardi.')
        return []

    now = _uk_now()
    live_events = [event for event in all_events if _event_live(event, now)]
    counts = {}
    for event in live_events:
        category = event.get('category') or ''
        counts[category] = counts.get(category, 0) + 1

    itemlist = [item.clone(
        title='Tutti gli eventi (%d)' % len(live_events),
        fulltitle='Tutti gli eventi live',
        plot='%d eventi live in questo momento' % len(live_events),
        sport='',
        action='events',
        kind='sport'
    )]
    for category in sports_list:
        count = counts.get(category, 0)
        if not count:
            continue
        itemlist.append(item.clone(
            title='%s (%d)' % (category, count),
            fulltitle=category,
            plot='%d eventi live' % count,
            sport=category,
            action='events',
            kind='sport'
        ))
    return itemlist


def _supported_channels(channels):
    """Filtra i canali dell'evento tenendo solo quelli con una sorgente.

    Il catalogo TimStreams è già in cache e non costa rete; il widget /plus/
    viene interrogato solo per gli altri canali, in parallelo e con cache.
    L'ordine originale del calendario viene mantenuto.
    """
    if not channels:
        return []

    results = [False] * len(channels)
    pending = []
    for index, channel in enumerate(channels):
        name = channel.get('name') or ''
        if name and _tims_urls_for_name(name):
            results[index] = True
        else:
            pending.append(index)

    if pending:
        with futures.ThreadPoolExecutor(max_workers=4) as executor:
            checked = list(executor.map(
                lambda index: _plus_supported(channels[index].get('id')),
                pending))
        for index, supported in zip(pending, checked):
            results[index] = supported

    return [channel for channel, supported in zip(channels, results)
            if supported]


def event(item):
    logger.debug()
    channels = item.__dict__.get('channels') or []
    if not channels:
        platformtools.dialog_ok('DaddyLive',
                                'Nessun canale disponibile per questo evento.')
        return []

    event_title = item.__dict__.get('event_title') or item.title
    start = item.__dict__.get('event_time') or ''

    # Le sorgenti non riproducibili non vengono mostrate: un canale senza
    # corrispondenza nel catalogo TimStreams e senza un widget plus valido
    # non si può aprire, quindi sarebbe solo una voce che fallisce.
    supported = _supported_channels(channels)
    if not supported:
        logger.info('daddylive: evento senza sorgenti supportate (%s)'
                    % event_title)
        platformtools.dialog_ok('DaddyLive',
                                'Nessuna sorgente supportata per questo evento.')
        return []

    itemlist = []
    for channel in supported:
        name = channel.get('name') or ('Canale %s' % channel.get('id'))
        lines = []
        if start:
            lines.append('[B]%s[/B]' % start)
        lines.append(event_title)
        lines.append('Canale %s' % channel.get('id'))
        itemlist.append(item.clone(
            title=name,
            fulltitle=name,
            plot='\n'.join(lines),
            item_id=channel.get('id') or '',
            channel_name=name,
            action='findvideos',
            kind='channel'
        ))
    return itemlist


# ============================================================
# Risoluzione stream: xstream.st -> playlist candyshop
# ============================================================

def _parse_stream_urls(text):
    match = re.search(r'const\s+streamUrls\s*=\s*\[(.*?)\];', text, re.S)
    if not match:
        return []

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


def _normalize_channel_name(value):
    value = (value or '').lower()
    value = unicodedata.normalize('NFKD', value)
    value = ''.join(char for char in value if not unicodedata.combining(char))
    value = re.sub(r'\([^)]*\)', ' ', value)
    value = value.replace('+', ' plus ')
    value = _NAME_NOISE_RE.sub(' ', value)
    value = re.sub(r'[^a-z0-9]+', ' ', value)
    value = _NAME_PLUS_RE.sub('plus ', value)
    return re.sub(r'\s+', ' ', value).strip()


def _tims_catalog(force=False):
    """Mappa nome canale -> URL prodigyliquise, dal catalogo TimStreams."""
    now = time.time()
    with _TIMS_LOCK:
        cached = _TIMS_CACHE['by_name']
        if not force and cached and now - _TIMS_CACHE['time'] < _TIMS_TTL:
            return cached

        bases = [TIMSTREAMS_HOST, TIMSTREAMS_BACKUP]
        try:
            configured = support.config.get_channel_url(name='timstreams')
            if configured:
                bases.insert(0, configured.rstrip('/'))
        except Exception:
            pass

        data = None
        for base in bases:
            try:
                response = _http_get(base + '/api/channels',
                                     headers={'Accept': 'application/json',
                                              'Referer': base + '/'},
                                     timeout=(5, 15), retries=0)
                response.raise_for_status()
                data = response.json()
                break
            except Exception as exc:
                logger.info('daddylive: catalogo TimStreams non disponibile '
                            'su %s (%s)' % (base, exc))

        if not isinstance(data, dict):
            if cached:
                return cached
            return {}

        by_name = {}
        counts = {}
        for channel in data.get('channels') or []:
            name = channel.get('name') or ''
            urls = [stream.get('url')
                    for stream in channel.get('streams') or []
                    if stream.get('url')]
            if not name or not urls:
                continue
            key = _normalize_channel_name(name)
            if not key:
                continue
            counts[key] = counts.get(key, 0) + 1
            by_name.setdefault(key, urls)

        # Nomi ambigui (es. "DAZN 1" per più paesi): non li usiamo.
        for key in [key for key, count in counts.items() if count > 1]:
            by_name.pop(key, None)

        _TIMS_CACHE['time'] = now
        _TIMS_CACHE['by_name'] = by_name
        logger.info('daddylive: %d canali TimStreams indicizzati' % len(by_name))
        return by_name


def _tims_urls_for_name(name):
    key = _normalize_channel_name(name)
    if not key:
        return []
    return list(_tims_catalog().get(key) or [])


def _plus_player_url(channel_id, timeout=(5, 12)):
    """Pagina player puntata dal widget /plus/ del canale indicato."""
    page_url = _PLUS_URL % str(channel_id)
    response = _http_get(page_url,
                         headers={'Referer': host + '/watch.php?id=%s'
                                               % str(channel_id)},
                         timeout=timeout, retries=0)
    response.raise_for_status()

    match = re.search(r'<iframe[^>]*src="([^"]+)"',
                      response.text or '', re.I)
    if not match:
        raise IOError('iframe assente nella pagina plus')

    target = urljoin(page_url, html_unescape(match.group(1)))
    parsed = urlparse(target)
    if _host_in(target):
        raise IOError('provider plus non supportato (%s)' % parsed.netloc)
    if parsed.netloc not in (TIMS_PLAYER_HOST, 'ehgembxe.cfd'):
        raise IOError('provider plus non supportato (%s)' % parsed.netloc)

    slug = parsed.path.strip('/')
    if not _RANDOM_SLUG_RE.match(slug):
        # Gli slug descrittivi (es. "skysportstennis-uk") sono spesso
        # scaduti: il nome vero viene recuperato dal catalogo TimStreams.
        raise IOError('slug player plus non aggiornato (%s)' % slug)

    return target


# Un canale è mostrabile solo se ha almeno una sorgente riproducibile: il
# nome nel catalogo TimStreams oppure il widget /plus/ su un provider
# supportato. Il controllo plus costa una richiesta, quindi va in cache: la
# lista dei canali di un evento viene ricostruita a ogni apertura.
_PLUS_TTL = 5 * 60
_PLUS_LOCK = threading.Lock()
_PLUS_CACHE = {}


def _plus_supported(channel_id):
    """True se il widget /plus/ punta a un provider supportato."""
    key = str(channel_id or '')
    if not key:
        return False
    now = time.time()
    with _PLUS_LOCK:
        cached = _PLUS_CACHE.get(key)
        if cached and now - cached[0] < _PLUS_TTL:
            return cached[1]

    try:
        _plus_player_url(key, timeout=(3, 6))
        supported = True
    except Exception:
        supported = False

    with _PLUS_LOCK:
        _PLUS_CACHE[key] = (now, supported)
    return supported


def _xstream_urls(channel_id):
    """Playlist candyshop esposte da xstream.st per il canale indicato.

    La pagina del player che usa ancora xstream.st è /watch/stream-<id>.php:
    /stream/ e /hub/ sono passati al widget Turnstile di dembed. xstream non
    controlla il Referer, ma lo inviamo comunque corretto e come ultimo
    tentativo ripetiamo senza header.
    """
    url = XSTREAM_URL % str(channel_id)
    if _host_in(url):
        raise IOError('provider non supportato (%s)'
                      % urlparse(url).netloc)
    referers = (
        PLAYER_URL % str(channel_id),
        '',
    )

    last_error = None
    for referer in referers:
        headers = {'Referer': referer} if referer else {}
        try:
            response = _http_get(url, headers=headers, timeout=(6, 15),
                                 retries=0)
            response.raise_for_status()
            urls = _parse_stream_urls(response.text)
            if urls:
                return urls
            last_error = IOError('streamUrls non trovato')
        except Exception as exc:
            last_error = exc

    raise last_error or IOError('streamUrls non trovato')


def _fetch_playlist(url, timeout=(5, 12), referer=''):
    headers = {'Referer': referer} if referer else None
    response = _http_get(url, headers=headers, timeout=timeout, retries=0)
    if response.status_code in (403, 404, 410):
        raise IOError('playlist HTTP %s' % response.status_code)
    response.raise_for_status()

    text = response.text or ''
    if '#EXTM3U' not in text[:1000]:
        raise IOError('playlist non valida')
    return text, (response.url or url)


def _resolve_channel(channel_id):
    """Playlist candyshop di xstream.st, usata come ultimo fallback."""
    try:
        urls = _xstream_urls(channel_id)
    except Exception as exc:
        raise IOError('xstream non disponibile (%s)' % exc)

    deadline = time.time() + 18.0
    last_error = None
    for url in urls:
        remaining = deadline - time.time()
        if remaining <= 0:
            break
        try:
            text, used_url = _fetch_playlist(url)
            return used_url, text, url, ''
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
    return response.content


# ============================================================
# Proxy HTTP locale (playlist e segmenti)
# ============================================================

_PROXY = {
    'channel_id': '',
    'media_url': '',
    'text': '',
    'base_url': '',
    'referer': '',
    'fetched_at': 0.0,
    'refresh_lock': threading.RLock()
}


def _live_playlist():
    """Playlist corrente, con rinnovo trasparente del token."""
    with _PROXY['refresh_lock']:
        now = time.time()
        if _PROXY['text'] and now - _PROXY['fetched_at'] < 2.0:
            return _PROXY['text'], _PROXY['base_url']

        media_url = _PROXY['media_url']
        try:
            text, base_url = _fetch_playlist(
                media_url, timeout=(5, 10), referer=_PROXY['referer'])
        except Exception as exc:
            logger.info('daddylive: playlist scaduta, rinnovo (%s)' % exc)
            channel_id = _PROXY['channel_id']
            if not channel_id:
                raise
            media_url, text, _source, referer = _resolve_channel(channel_id)
            base_url = media_url
            _PROXY['media_url'] = media_url
            _PROXY['referer'] = referer
            logger.info('daddylive: URL stream aggiornato')

        _PROXY['text'] = text
        _PROXY['base_url'] = base_url
        _PROXY['fetched_at'] = time.time()
        return text, base_url


class _XstreamBackend(object):
    """Backend del proxy condiviso per le playlist candyshop di xstream."""

    name = 'daddylive'

    def playlist(self, upstream):
        if not upstream:
            return _live_playlist()
        try:
            return _fetch_playlist(upstream, referer=_PROXY['referer'])
        except Exception:
            # Il token del variant è scaduto: si riparte dalla playlist
            # principale, che viene risolta di nuovo.
            return _live_playlist()

    def segment(self, url):
        # I segmenti candyshop hanno estensione .js ma sono MPEG-TS: il proxy
        # condiviso li serve già come video/mp2t.
        return _get_segment(url)

    def resource(self, url):
        referer = _PROXY.get('referer') or ''
        headers = {'Referer': referer} if referer else None
        response = _http_get(url, headers=headers, timeout=(5, 15),
                             retries=0)
        response.raise_for_status()
        content_type = str(response.headers.get('Content-Type')
                           or 'application/octet-stream')
        return response.content, content_type


_proxy = hlsproxy.Proxy('daddylive', _XstreamBackend())


def _start_proxy(channel_id, media_url, text, referer=''):
    with _PROXY['refresh_lock']:
        _PROXY['channel_id'] = str(channel_id)
        _PROXY['media_url'] = media_url
        _PROXY['text'] = text or ''
        _PROXY['base_url'] = media_url
        _PROXY['referer'] = referer or ''
        _PROXY['fetched_at'] = time.time()

    return _proxy.start()


# ============================================================
# Play
# ============================================================

def _channel_name_for(channel_id, item):
    """Nome ufficiale del canale, utile per la ricerca su TimStreams."""
    try:
        channels, _groups = _fetch_channels()
        for channel in channels:
            if str(channel.get('id')) == str(channel_id):
                return channel.get('title') or ''
    except Exception:
        pass
    return (item.__dict__.get('channel_name')
            or getattr(item, 'title', '') or '')


def findvideos(item):
    logger.debug()

    channel_id = str(item.__dict__.get('item_id')
                     or getattr(item, 'url', '') or '').strip()
    if not re.match(r'^\d+$', channel_id):
        logger.error('daddylive: id canale non valido (%s)' % channel_id)
        return []

    channel_name = _channel_name_for(channel_id, item)

    # TimStreams: canali sportivi e feed live. L'API pubblica del canale
    # omonimo gestisce risoluzione, proxy condiviso, finestra live, ticket e
    # segmenti PNG (TikTok).
    candidates = []
    if channel_name:
        for page_url in _tims_urls_for_name(channel_name):
            if page_url not in candidates:
                candidates.append(page_url)
    try:
        page_url = _plus_player_url(channel_id)
        if page_url and page_url not in candidates:
            candidates.append(page_url)
    except Exception as exc:
        logger.info('daddylive: plus non disponibile per il canale %s (%s)'
                    % (channel_id, exc))

    for player_url in candidates:
        if _host_in(player_url):
            logger.info('daddylive: provider non supportato per il canale '
                        '%s (%s)' % (channel_id, urlparse(player_url).netloc))
            continue
        try:
            from channels import timstreams
            logger.info('daddylive: riproduzione canale %s da TimStreams (%s)'
                        % (channel_id, player_url))
            return timstreams.play_stream(item, player_url)
        except Exception as exc:
            logger.info('daddylive: TimStreams non ha risolto il canale %s '
                        '(%s)' % (channel_id, exc))

    try:
        media_url, text, _source, referer = _resolve_channel(channel_id)
    except Exception as exc:
        logger.error('daddylive: canale %s non disponibile (%s)'
                     % (channel_id, exc))
        platformtools.dialog_ok('DaddyLive',
                                'Canale non disponibile in questo momento.')
        return []

    port, sid = _start_proxy(channel_id, media_url, text, referer)
    local_url = 'http://127.0.0.1:%d/p/%s/playlist.m3u8' % (port, sid)
    logger.info('daddylive: riproduzione canale %s da %s'
                % (channel_id, local_url))

    play_item = item.clone(
        server='directo',
        url=local_url,
        manifest='hls',
        action='play',
        referer=PLAYER_URL % str(channel_id),
        title=item.title,
        live=True
    )

    return support.server(
        play_item, itemlist=[play_item],
        Download=False, Videolibrary=False, CheckLinks=False
    )
