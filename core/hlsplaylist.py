# -*- coding: utf-8 -*-
# ------------------------------------------------------------
# Utility condivise per playlist HLS
# ------------------------------------------------------------
#
# I canali sportivi (TimStreams, StreamCorner e, tramite TimStreams,
# DaddyLive) usano le stesse regole per leggere una playlist multimediale:
# durata dichiarata, sequenza, URL assoluti dei segmenti e costruzione della
# playlist locale. Tenere qui queste regole evita copie divergenti fra i
# canali e lascia nei file dei canali solo la logica specifica del provider.

import re
import threading
from collections import OrderedDict
from urllib.parse import urljoin


def is_playlist(text):
    """True se il testo e' un manifest HLS e non una pagina d'errore."""
    return bool(text) and '#EXTM3U' in text[:200]


def is_media_playlist(text):
    """True se il testo e' una playlist multimediale (non un master)."""
    if not is_playlist(text):
        return False
    if '#EXT-X-STREAM-INF' in text or '#EXT-X-MEDIA:' in text:
        return False
    return '#EXTINF' in text


def sequence(text):
    """Numero di sequenza della playlist (-1 se assente)."""
    match = re.search(r'#EXT-X-MEDIA-SEQUENCE:(\d+)', text or '')
    return int(match.group(1)) if match else -1


def target_duration(text):
    """Durata nominale di un segmento (#EXT-X-TARGETDURATION)."""
    match = re.search(r'#EXT-X-TARGETDURATION:\s*([0-9.]+)', text or '')
    try:
        return float(match.group(1)) if match else 0.0
    except (TypeError, ValueError):
        return 0.0


def entries(text, base_url):
    """[(sequenza, durata, url)] di una playlist multimediale.

    La media-sequence e' l'unico identificativo stabile di un segmento: gli
    URL possono cambiare firma fra un ticket e l'altro, la sequenza no.
    Un segmento senza durata valida non viene mai pubblicato: il player
    calcola l'anticipo live dividendo per la durata del segmento e un valore
    zero lo farebbe terminare (divisione per zero in inputstream.adaptive).
    """
    if (not text or '#EXT-X-STREAM-INF' in text
            or '#EXT-X-MEDIA:' in text):
        return []
    first = sequence(text)
    if first < 0:
        first = 0
    result = []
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
        if duration > 0:
            result.append((
                first + index,
                duration,
                urljoin(base_url, stripped)
            ))
        index += 1
        duration = 0.0
    return result


def segments(text, base_url):
    """URL assoluti dei segmenti di una playlist multimediale."""
    return [url for _seq, _duration, url in entries(text, base_url)]


def build_playlist(source_text, segments_list):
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
    #segmenti ne' contenitore ("unhandled representation container type"),
    #disabilitando il video. Le vecchie DATERANGE inoltre non corrispondono
    #piu' ai segmenti pubblicati.
    """
    lines = ['#EXTM3U']
    for line in (source_text or '').splitlines():
        stripped = line.strip()
        if (stripped.startswith('#EXT-X-VERSION')
                or stripped == '#EXT-X-INDEPENDENT-SEGMENTS'):
            if stripped not in lines:
                lines.append(stripped)

    longest = max([duration for _seq, duration, _url in segments_list]
                  + [0.0])
    lines.append('#EXT-X-TARGETDURATION:%d'
                 % max(1, int(longest + 0.999)))
    lines.append('#EXT-X-MEDIA-SEQUENCE:%d' % segments_list[0][0])
    for _seq, duration, url in segments_list:
        lines.append('#EXTINF:%.3f,' % duration)
        lines.append(url)
    return '\n'.join(lines) + '\n'


def merge_window(state, text, base_url):
    """Unisce la nuova finestra ai segmenti gia' noti di una playlist live.

    Il server consegna quattro segmenti per volta, che si sovrappongono alla
    finestra precedente: accumulandoli la playlist locale resta piu' lunga di
    una singola finestra, cosi' il player ha sempre da dove ripartire.

    Restituisce (cambiata, segmenti): cambiata e' None se la finestra va
    ignorata (vuota o piu' vecchia di quella gia' pubblicata). Lo stato deve
    essere gia' protetto dal lock del chiamante.
    """
    found = entries(text, base_url)
    if not found:
        return None, []

    newest = found[-1][0]
    if state['sequence'] >= 0 and newest < state['sequence']:
        # Una risoluzione in background puo' finire dopo che il ticket ha
        # gia' consegnato una finestra piu' recente: non riavvolgiamo il
        # player con una playlist vecchia. Un salto enorme invece e' un
        # riavvio della numerazione lato server e va accettato.
        if state['sequence'] - newest < 1000:
            return None, []

    known = dict((seq, (duration, url))
                 for seq, duration, url in state['segments'])
    previous_newest = state['sequence']
    for seq, duration, url in found:
        known[seq] = (duration, url)

    # Quante posizioni nuove sono state aggiunte in coda: serve a
    # rinumerare le sequenze senza buchi.
    appended = len([seq for seq, _d, _u in found if seq > previous_newest])
    if previous_newest < 0:
        emit_last = newest
    else:
        emit_last = state['emit_last'] + appended

    target = target_duration(text) or state['target'] or 4.0
    window = max(6, min(10, int(round(30.0 / target))))
    ordered = sorted(known)[-window:]
    segments_list = [
        (seq, known[seq][0], known[seq][1]) for seq in ordered
    ]
    first_emit = max(0, emit_last - len(segments_list) + 1)
    emit_last = first_emit + len(segments_list) - 1
    emitted = [
        (first_emit + index, duration, url)
        for index, (_seq, duration, url) in enumerate(segments_list)
    ]

    changed = newest != previous_newest
    state['segments'] = segments_list
    state['emit_last'] = emit_last
    state['text'] = build_playlist(text, emitted)
    state['base_url'] = base_url
    state['sequence'] = newest
    if target > 0:
        state['target'] = target
    return changed, segments_list


class DurationStore(object):
    """Mappa URL -> durata (#EXTINF) della finestra condivisa fra i canali."""

    def __init__(self, max_size=128):
        self._lock = threading.Lock()
        self._entries = OrderedDict()
        self.max_size = max_size

    def clear(self):
        with self._lock:
            self._entries.clear()

    def remember(self, text, base_url):
        found = entries(text, base_url)
        if not found:
            return
        with self._lock:
            for _seq, duration, url in found:
                self._entries[url] = duration
                self._entries.move_to_end(url)
            while len(self._entries) > self.max_size:
                self._entries.popitem(last=False)

    def get(self, url):
        with self._lock:
            return self._entries.get(url, 0.0)
