# -*- coding: utf-8 -*-
"""Traduzioni condivise per i canali con eventi live.

I siti sportivi sono quasi sempre in inglese: giorni, mesi e categorie
finiscono nelle liste Kodi così come arrivano. Qui stanno le traduzioni
comuni, così DaddyLive, TimStreams e StreamCorner mostrano le stesse
etichette e non duplicano gli stessi dizionari.

Il modulo è puro Python e non dipende da Kodi: può essere importato anche
dai test.
"""

import re


# ============================================================
# Categorie e generi
# ============================================================

# Chiave: etichetta del sito in minuscolo. Le sigle e i nomi propri
# (NBA, NHL, NFL, ...) non vanno tradotti: se mancano dall'elenco restano
# invariati. Le voci identiche (Tennis, Cricket, Golf, ...) sono incluse
# perché rendono esplicito quali categorie sono già in italiano.
SPORT_LABELS = {
    # DaddyLive (calendario)
    'upcoming events': 'Eventi in programma',
    'tv shows': 'Programmi TV',
    'england - league one': 'Inghilterra - League One',
    'england - league two': 'Inghilterra - League Two',
    'scottish championship': 'Campionato scozzese',
    'scottish premiership': 'Premiership scozzese',
    'all soccer events': 'Tutti gli eventi di calcio',
    'wrestling (nxt)': 'Wrestling (NXT)',
    'college wrestling': 'Wrestling universitario',
    'snooker': 'Snooker',
    'am. football (ncaaf)': 'Football americano (NCAAF)',
    'euroleague basketball': 'Basket Eurolega',
    'eurocup basketball': 'Basket Eurocup',
    'nba g-league basketball': 'Basket NBA G-League',
    'nba basketball': 'Basket NBA',
    "men's college basketball": 'Basket universitario maschile',
    "women's college basketball": 'Basket universitario femminile',
    'european handball': 'Pallamano europea',
    'horse racing': 'Corse dei cavalli',
    'khl/mhl ice hockey': 'Hockey su ghiaccio KHL/MHL',
    'nhl ice hockey': 'Hockey su ghiaccio NHL',
    "men's college ice hockey": 'Hockey su ghiaccio universitario maschile',
    'ahl ice hockey': 'Hockey su ghiaccio AHL',
    'echl ice hockey': 'Hockey su ghiaccio ECHL',
    'ushl ice hockey': 'Hockey su ghiaccio USHL',
    'fivb volleyball': 'Pallavolo FIVB',
    'water polo': 'Pallanuoto',
    'winter sports': 'Sport invernali',

    # TimStreams (generi della API)
    'motorsport': 'Motori',
    'fighting': 'Arti marziali',
    'professional wrestling': 'Wrestling',
    'american football': 'Football americano',
    'live shows': 'Spettacoli dal vivo',
    'others / uncategorized': 'Altro',
    'tba': 'Da definire',
    'sports': 'Sport',
    'entertainment': 'Intrattenimento',
    'cartoons': 'Cartoni animati',
    'movies/cinema': 'Film / Cinema',
    'news/politics': 'Notizie / Politica',

    # StreamCorner (categorie dei provider)
    'football': 'Football americano',
    'ice hockey': 'Hockey su ghiaccio',
    'mma': 'Arti marziali miste',
    'ufc': 'UFC',
    'boxing': 'Pugilato',
    'racing': 'Motori',
    'motor racing': 'Motori',
    'formula 1': 'Formula 1',
    'f1': 'Formula 1',
    'esports': 'eSport',
    'athletics': 'Atletica',
    'badminton': 'Badminton',
    'squash': 'Squash',
    'table tennis': 'Tennistavolo',
    'aussie rules': 'Football australiano',
    'lacrosse': 'Lacrosse',
    'skiing': 'Sci',
    'snowboarding': 'Snowboard',
    '24/7 streams': 'Canali 24/7',
    'news': 'Notizie',
    'movies': 'Film',
    'music': 'Musica',

    # Categorie comuni
    'soccer': 'Calcio',
    'basketball': 'Basket',
    'baseball': 'Baseball',
    'tennis': 'Tennis',
    'hockey': 'Hockey',
    'darts': 'Freccette',
    'cricket': 'Cricket',
    'cycling': 'Ciclismo',
    'rugby': 'Rugby',
    'golf': 'Golf',
    'futsal': 'Futsal',
    'handball': 'Pallamano',
    'volleyball': 'Pallavolo',
    'poker': 'Poker',
    'other': 'Altro',
    'others': 'Altro',
}

_SPACES_RE = re.compile(r'\s+')


def _key(value):
    return _SPACES_RE.sub(' ', str(value or '')).strip().lower()


def sport_label(value):
    """Etichetta italiana della categoria; se non è nota resta originale."""
    if not value:
        return ''
    text = str(value).strip()
    return SPORT_LABELS.get(_key(text), text)


def translate_title(title):
    """Traduce il prefisso di categoria dei titoli "Sport: evento".

    Il resto del titolo (squadre, competizione, numero di episodio) non
    viene toccato: sono nomi propri e non vanno tradotti.
    """
    text = str(title or '')
    prefix, separator, rest = text.partition(':')
    if not separator:
        return text
    label = sport_label(prefix)
    if _key(label) == _key(prefix):
        return text
    return '%s:%s' % (label, rest)


# ============================================================
# Giorni e date
# ============================================================

_WEEKDAYS = (
    'lunedì', 'martedì', 'mercoledì', 'giovedì', 'venerdì', 'sabato',
    'domenica',
)
_MONTHS = (
    'gennaio', 'febbraio', 'marzo', 'aprile', 'maggio', 'giugno', 'luglio',
    'agosto', 'settembre', 'ottobre', 'novembre', 'dicembre',
)

# Nomi inglesi (completi e abbreviati) usati nei calendari dei siti.
_DATE_WORDS = {
    'monday': 'lunedì', 'tuesday': 'martedì', 'wednesday': 'mercoledì',
    'thursday': 'giovedì', 'friday': 'venerdì', 'saturday': 'sabato',
    'sunday': 'domenica',
    'mon': 'lun', 'tue': 'mar', 'tues': 'mar', 'wed': 'mer', 'thu': 'gio',
    'thur': 'gio', 'thurs': 'gio', 'fri': 'ven', 'sat': 'sab', 'sun': 'dom',
    'january': 'gennaio', 'february': 'febbraio', 'march': 'marzo',
    'april': 'aprile', 'may': 'maggio', 'june': 'giugno', 'july': 'luglio',
    'august': 'agosto', 'september': 'settembre', 'october': 'ottobre',
    'november': 'novembre', 'december': 'dicembre',
    'jan': 'gen', 'feb': 'feb', 'mar': 'mar', 'apr': 'apr', 'jun': 'giu',
    'jul': 'lug', 'aug': 'ago', 'sep': 'set', 'sept': 'set', 'oct': 'ott',
    'nov': 'nov', 'dec': 'dic',
}

_ORDINAL_RE = re.compile(r'\b(\d{1,2})(?:st|nd|rd|th)\b', re.I)
_DATE_WORD_RE = re.compile(
    r'\b(%s)\b' % '|'.join(sorted(_DATE_WORDS, key=len, reverse=True)), re.I)


def translate_date(value):
    """Traduce giorni e mesi inglesi in una data testuale.

    Gestisce anche i suffissi ordinali ("15th December" -> "15 dicembre")
    e capitalizza il giorno iniziale: "Tuesday 15th December 2026" ->
    "Martedì 15 dicembre 2026".
    """
    text = _ORDINAL_RE.sub(r'\1', str(value or ''))
    text = _DATE_WORD_RE.sub(
        lambda match: _DATE_WORDS[match.group(1).lower()], text)
    if text:
        text = text[:1].upper() + text[1:]
    return text


def format_date(value):
    """Data completa in italiano: "Martedì 15 dicembre 2026"."""
    try:
        weekday = _WEEKDAYS[value.weekday()].capitalize()
        month = _MONTHS[value.month - 1]
        return '%s %d %s %d' % (weekday, value.day, month, value.year)
    except (AttributeError, IndexError, TypeError):
        return translate_date(value)
