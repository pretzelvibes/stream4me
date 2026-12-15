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
# La risoluzione dei flussi passa da un solo provider:
#
#  - TimStreams: il canale viene cercato per nome nel suo catalogo (API
#    /api/channels) e risolto sulla pagina prodigyliquise.ddns.net; in
#    alternativa si segue l'iframe del widget /plus/ di DaddyLive, che punta
#    allo stesso provider. La riproduzione usa l'API pubblica di channels/
#    timstreams.py e il proxy condiviso di core/hlsproxy.py (finestra live,
#    ticket e segmenti PNG).
#
# Gli altri provider che compaiono nelle pagine (xstream/candyshop, i widget
# Turnstile di dembed, le pagine "shopping") non restituiscono flussi
# riproducibili: sono elencati in _UNSUPPORTED_HOSTS e vengono scartati prima
# di ogni tentativo, così il canale non perde tempo dietro a un fallback che
# non può funzionare.

import re
import threading
import time
import unicodedata
from concurrent import futures
from datetime import datetime, timedelta, timezone
from html import unescape as html_unescape
from urllib.parse import urljoin, urlparse

from core import liveevents, support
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
_TIMS_CACHE = {'time': 0.0, 'by_name': {}, 'by_title': {}}

_NAME_NOISE_RE = re.compile(
    r'\b(?:usa|uk|us|italia|italy|de|germany|france|fr|pl|poland|portugal|'
    r'pt|spain|es|mena|hd|fhd|uhd|4k|live|ca|canada)\b',
    re.I)
_NAME_PLUS_RE = re.compile(r'(\bplus\b\s*)+', re.I)

# Alias fra il nome usato da DaddyLive e quello esatto del catalogo
# TimStreams, per i casi in cui i due siti non hanno parole in comune:
# "DAZN IT" è il canale italiano, che il catalogo chiama "DAZN 1 Italia".
# La chiave tollerante "dazn 1" non basta perché è condivisa dai DAZN di
# Italia, Spagna, Germania, Portogallo e USA e viene scartata come ambigua.
_NAME_ALIASES = {
    'dazn it': 'dazn 1 italia',
}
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

# Il calendario antepone a titoli e categorie un'emoji dello sport e la
# bandiera dei partecipanti. Nella lista Kodi sono solo rumore: le togliamo
# insieme ai selettori di variazione e ai tag delle bandiere.
_EMOJI_RE = re.compile(
    '['
    '\u2600-\u27bf'          # simboli, dingbat e prime emoji
    '\u2b00-\u2bff'          # frecce e forme aggiuntive
    '\U0001f000-\U0001faff'  # emoji, pittogrammi e bandiere
    '\U000e0020-\U000e007f'  # tag usati dalle bandiere
    '\ufe0e\ufe0f'           # selettori di presentazione
    '\u20e3'                 # keycap
    '\u200d'                 # zero width joiner
    ']+'
)

# Le partite senza emittente riportano un canale segnaposto che non ha
# nessuno stream: se lo tenessimo, l'evento comparirebbe in lista per poi
# fallire all'apertura.
_PLACEHOLDER_CHANNEL_RE = re.compile(r'^\s*channel not listed', re.I)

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
# ossia la variante PPV. Sono gli stessi id dei canali, quindi la risoluzione
# passa dal catalogo TimStreams come per gli altri eventi.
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
    # Il sito codifica alcune entità due volte ("A&amp;amp;M"): un solo
    # passaggio lascerebbe "A&amp;M" visibile nella lista.
    value = value or ''
    for _ in range(3):
        unescaped = html_unescape(value)
        if unescaped == value:
            break
        value = unescaped
    value = _TAG_RE.sub(' ', value)
    return re.sub(r'\s+', ' ', value).strip()


def _clean_label(value):
    """Testo per la UI: senza emoji o bandiere e con gli spazi compatti."""
    value = _EMOJI_RE.sub(' ', _clean_text(value))
    return re.sub(r'\s+', ' ', value).strip()


def _event_title(value):
    """Titolo dell'evento senza emoji e con la categoria in italiano."""
    value = re.sub(r'\s+:\s*', ': ', _clean_label(value))
    return liveevents.translate_title(value.strip(' -:'))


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
            category = _clean_label(match.group('category'))
            label = liveevents.sport_label(category)
            if label and label not in sports:
                sports.append(label)
            continue

        block = match.group('event') or ''
        channels = []
        seen_ids = set()
        for link in _CHANNEL_LINK_RE.finditer(block):
            channel_id = link.group(1)
            if channel_id in seen_ids:
                continue
            match_name = _CHANNEL_TITLE_RE.search(link.group(0))
            name = _clean_label(match_name.group(1) if match_name else '')
            if not name:
                name = _clean_label(link.group(2))
            if _PLACEHOLDER_CHANNEL_RE.match(name):
                continue
            if not name:
                name = 'Canale %s' % channel_id
            seen_ids.add(channel_id)
            channels.append({'id': channel_id, 'name': name})

        # Senza canali l'evento non è riproducibile: lo saltiamo.
        if not channels:
            continue

        match_time = _EVENT_TIME_RE.search(block)
        start = (match_time.group(1) if match_time else '').strip()

        match_title = _EVENT_TITLE_RE.search(block)
        title = _event_title(match_title.group(1) if match_title else '')
        if not title:
            match_attr = _EVENT_ATTR_RE.search(block)
            title = _event_title(match_attr.group(1) if match_attr else '')
            # Il data-title termina con l'orario di inizio.
            title = _event_title(_CLOCK_SUFFIX_RE.sub('', title))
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
            'sport': liveevents.sport_label(category),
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
        title = _event_title(match_title.group(1) if match_title else '')
        if not title:
            match_alt = _FEATURED_ALT_RE.search(block)
            title = _event_title(match_alt.group(1) if match_alt else '')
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

    names = []
    for channel in event.get('channels') or []:
        name = channel.get('name')
        if name and name not in names:
            names.append(name)
    lines = ['[B]%s[/B]' % start]
    if local is not None:
        lines.append(liveevents.format_date(local))
    elif event.get('day'):
        lines.append(liveevents.translate_date(event['day']))
    sport = event.get('sport') or event.get('category')
    if sport:
        lines.append('Sport: %s' % sport)
    if names:
        lines.append('Canali: %s' % ', '.join(names))

    return item.clone(
        title=title,
        fulltitle=title,
        plot='\n'.join(lines),
        channels=event.get('channels') or [],
        event_title=event.get('title') or '',
        event_time=start,
        event_time_uk=site_start,
        sport=sport or '',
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
        haystack = ('%s %s %s' % (event.get('title', ''),
                                  event.get('category', ''),
                                  event.get('sport', ''))).lower()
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
            plot='',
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
                if (not sport or event.get('sport') == sport)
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
        category = event.get('sport') or event.get('category') or ''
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
# Risoluzione stream: catalogo TimStreams
# ============================================================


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


def _catalog_title_key(value):
    """Chiave stretta del nome di catalogo: conserva il paese.

    _normalize_channel_name toglie il paese ("DAZN 1 Italia" -> "dazn 1") per
    tollerare le differenze fra i due siti, ma così i canali omonimi di paesi
    diversi finiscono sulla stessa chiave e vengono scartati come ambigui.
    Questa variante serve ai nomi completi (es. "dazn 1 italia"), che sono
    univoci e quindi sicuri.
    """
    value = (value or '').lower()
    value = unicodedata.normalize('NFKD', value)
    value = ''.join(char for char in value if not unicodedata.combining(char))
    value = re.sub(r'\([^)]*\)', ' ', value)
    value = value.replace('+', ' plus ')
    value = re.sub(r'[^a-z0-9]+', ' ', value)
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
        by_title = {}
        counts = {}
        title_counts = {}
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

            title_key = _catalog_title_key(name)
            if title_key:
                title_counts[title_key] = title_counts.get(title_key, 0) + 1
                by_title.setdefault(title_key, urls)

        # Nomi ambigui (es. "DAZN 1" per più paesi): non li usiamo.
        for key in [key for key, count in counts.items() if count > 1]:
            by_name.pop(key, None)
        for key in [key for key, count in title_counts.items() if count > 1]:
            by_title.pop(key, None)

        _TIMS_CACHE['time'] = now
        _TIMS_CACHE['by_name'] = by_name
        _TIMS_CACHE['by_title'] = by_title
        logger.info('daddylive: %d canali TimStreams indicizzati' % len(by_name))
        return by_name


def _tims_urls_for_name(name):
    key = _normalize_channel_name(name)
    if not key:
        return []

    catalog = _tims_catalog()
    by_title = _TIMS_CACHE['by_title']

    # 1. Alias espliciti: il nome di DaddyLive non ha nulla in comune con
    #    quello del catalogo, quindi va indicato a mano.
    alias = _NAME_ALIASES.get(_catalog_title_key(name)) or _NAME_ALIASES.get(key)
    if alias:
        urls = by_title.get(alias)
        if urls:
            return list(urls)

    # 2. Nome completo di catalogo ("dazn 1 spain"): univoco, quindi sicuro
    #    anche quando la chiave senza paese sarebbe ambigua.
    urls = by_title.get(_catalog_title_key(name))
    if urls:
        return list(urls)

    # 3. Chiave tollerante, per le differenze di scrittura fra i due siti.
    return list(catalog.get(key) or [])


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

    if not candidates:
        logger.error('daddylive: canale %s non disponibile, TimStreams non ha '
                     'una sorgente per questo canale' % channel_id)
    elif len(candidates) == 1:
        logger.error('daddylive: canale %s non disponibile, la sorgente '
                     'TimStreams non ha risposto' % channel_id)
    else:
        logger.error('daddylive: canale %s non disponibile, nessuna delle %d '
                     'sorgenti TimStreams ha risposto'
                     % (channel_id, len(candidates)))
    platformtools.dialog_ok('DaddyLive',
                            'Canale non disponibile in questo momento.')
    return []
