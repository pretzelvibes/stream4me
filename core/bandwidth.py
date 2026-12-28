# -*- coding: utf-8 -*-
# ------------------------------------------------------------
# Diagnostico di banda condiviso per i flussi live
# ------------------------------------------------------------
#
# I canali live (TimStreams, StreamCorner e, tramite TimStreams, DaddyLive)
# scaricano i segmenti con il proxy locale. Qui sta la parte comune:
#
#  - misura la velocita' reale dei download gia' in corso (nessun traffico
#    aggiuntivo) e il bitrate richiesto dal flusso;
#  - segnala una sola volta per sessione se la linea non regge il live;
#  - mostra un popup breve con bitrate, qualita' video e connessione
#    richiesta/disponibile;
#  - ricava la risoluzione del video dal primo segmento MPEG-TS (SPS H.264).
#
# Il modulo e' puro Python e non dipende da Kodi: logger e notifiche vengono
# importati solo quando servono, cosi' i test offline possono usarlo da soli.

import threading
from collections import deque

# Valori usati anche dai test e dai canali (alias compatibili).
MIN_SAMPLES = 3       # campioni minimi prima di decidere
MIN_MEDIA = 8.0       # secondi di flusso rappresentati dai campioni
TOLERANCE = 1.05      # oltre il 5% di deficit la finestra non basta
MIN_BYTES = 100000    # scarta risposte d'errore o pagine HTML
MAX_SAMPLES = 5
MAX_SCAN_TRIES = 3    # segmenti esaminati alla ricerca di una SPS
SPS_SCAN_BYTES = 262144

# Stato condiviso fra i canali. Va mutato sul posto (mai riassegnato) perche'
# channels/timstreams.py ne espone gli alias usati dai test esistenti.
_LOCK = threading.RLock()
_SAMPLES = deque(maxlen=MAX_SAMPLES)
_STATE = {}


def _default_state(channel=''):
    return {
        'channel': channel or '',
        'announce': False,
        'quality': '',
        'resolution': '',
        'width': 0,
        'height': 0,
        'bitrate': 0.0,
        'available': 0.0,
        'required': 0.0,
        'notified': False,
        'logged': False,
        'info_shown': False,
        'scan_tries': 0,
    }


_STATE.update(_default_state())


def reset(channel=''):
    """Azzera la sessione: nuova riproduzione, nuovi campioni e nuovi avvisi."""
    with _LOCK:
        _SAMPLES.clear()
        _STATE.clear()
        _STATE.update(_default_state(channel))


def configure(channel=None, announce=None, quality=None, bitrate=None):
    """Aggiorna i dati noti del sorgente senza toccare i campioni raccolti."""
    with _LOCK:
        if channel is not None:
            _STATE['channel'] = channel or ''
        if announce is not None:
            _STATE['announce'] = bool(announce)
        if quality is not None:
            _STATE['quality'] = quality or ''
        if bitrate is not None:
            try:
                _STATE['bitrate'] = max(0.0, float(bitrate))
            except (TypeError, ValueError):
                pass


def start_session(channel='', announce=False, quality='', bitrate=0.0):
    """Apre una nuova sessione di riproduzione per il canale indicato."""
    reset(channel)
    configure(channel=channel, announce=announce, quality=quality,
              bitrate=bitrate)


def snapshot():
    """Copia dei valori correnti, sicura da usare fuori dal lock."""
    with _LOCK:
        info = dict(_STATE)
        info['samples'] = len(_SAMPLES)
        return info


def _logger():
    try:
        from platformcode import logger
        return logger
    except Exception:
        return None


def _log(level, message):
    logger = _logger()
    if logger is None:
        return
    try:
        getattr(logger, level)(message)
    except Exception:
        pass


def _dialog(heading, message, icon, timeout, sound=False):
    try:
        from platformcode import platformtools
        platformtools.dialog_notification(
            heading, message, icon=icon, time=timeout, sound=sound)
    except Exception:
        pass


# ============================================================
# Formattazione dei messaggi
# ============================================================

def _format_bitrate(value):
    try:
        return '%.1f' % float(value)
    except (TypeError, ValueError):
        return '0.0'


# La notifica di Kodi (skin Estuary) ha una larghezza fissa ridotta e mostra
# circa due righe: testi lunghi partono in scorrimento e restano illeggibili.
# Teniamo quindi due righe corte, ognuna ben sotto i 450 px del font usato.
_INFO_TIMEOUT = 10000
_WARNING_TIMEOUT = 12000


def _bitrate_quality_line(bitrate, quality):
    line = 'Bitrate: %s Mbit/s' % _format_bitrate(bitrate)
    if quality:
        line += ' \u00b7 ' + quality
    return line


def format_source_info(info=None):
    """Testo del popup: bitrate, qualita' video, connessione richiesta e disponibile."""
    if info is None:
        info = snapshot()
    bitrate = info.get('bitrate') or info.get('required') or 0.0
    quality = info.get('quality') or 'non rilevata'
    required = info.get('required') or 0.0
    available = info.get('available') or 0.0
    first = _bitrate_quality_line(bitrate, quality)
    second = ('Richiesta: %s \u00b7 Disponibile: %s Mbit/s'
              % (_format_bitrate(required), _format_bitrate(available)))
    return first + '\n' + second


def _emit(event, info):
    kind = event
    channel = info.get('channel') or 'live'
    available = info.get('available') or 0.0
    required = info.get('required') or 0.0
    bitrate = info.get('bitrate') or required
    quality = info.get('quality') or ''

    if kind == 'warning':
        message = ('%s\nRichiesta: %s \u00b7 Disponibile: %s Mbit/s'
                   % (_bitrate_quality_line(bitrate, quality),
                      _format_bitrate(required), _format_bitrate(available)))
        _log('warning', '%s: banda insufficiente, %s'
             % (channel, message.replace('\n', ' | ')))
        # Anche nell'avviso di deficit mostriamo la qualita' e il bitrate
        # del sorgente, cosi' l'utente capisce cosa non regge la linea.
        _dialog('Connessione insufficiente', message, icon=1,
                timeout=_WARNING_TIMEOUT)
        return

    message = format_source_info(info)
    _log('debug', '%s: sorgente live, %s'
         % (channel, message.replace('\n', ' | ')))
    _dialog('Sorgente live', message, icon=0, timeout=_INFO_TIMEOUT)


# ============================================================
# Misurazione
# ============================================================

def sample(size, elapsed, duration):
    """Registra un download reale e valuta banda disponibile e richiesta.

    size      byte scaricati del segmento
    elapsed   secondi impiegati per il download
    duration  secondi di flusso coperti dal segmento (#EXTINF)
    """
    try:
        size = int(size)
        elapsed = float(elapsed)
        duration = float(duration)
    except (TypeError, ValueError):
        return None
    if size < MIN_BYTES or elapsed <= 0 or duration <= 0:
        return None

    event = None
    info = None
    with _LOCK:
        if _STATE['notified']:
            return None
        _SAMPLES.append((size, elapsed, duration))
        if len(_SAMPLES) < MIN_SAMPLES:
            return None
        total_bytes = sum(item[0] for item in _SAMPLES)
        total_seconds = sum(item[1] for item in _SAMPLES)
        total_media = sum(item[2] for item in _SAMPLES)
        if total_seconds <= 0 or total_media < MIN_MEDIA:
            return None

        available = total_bytes / total_seconds * 8 / 1e6
        required = total_bytes / total_media * 8 / 1e6
        _STATE['available'] = available
        _STATE['required'] = required
        if not _STATE['bitrate']:
            _STATE['bitrate'] = required

        if required <= available * TOLERANCE:
            if not _STATE['logged']:
                _STATE['logged'] = True
                _log('debug',
                     '%s: banda ok, %.1f Mbit/s disponibili contro '
                     '%.1f Mbit/s richiesti'
                     % (_STATE['channel'] or 'live', available, required))
            if _STATE['announce'] and not _STATE['info_shown']:
                _STATE['info_shown'] = True
                event = 'info'
                info = dict(_STATE)
        else:
            _STATE['notified'] = True
            event = 'warning'
            info = dict(_STATE)

    if event:
        _emit(event, info)
    return event


# ============================================================
# Qualita' video dal primo segmento MPEG-TS (SPS H.264)
# ============================================================

class _BitReader(object):
    def __init__(self, data):
        self.data = data
        self.pos = 0
        self.nbits = len(data) * 8

    def u(self, count):
        value = 0
        for _ in range(count):
            if self.pos >= self.nbits:
                raise ValueError('SPS troncata')
            byte = self.data[self.pos >> 3]
            bit = 7 - (self.pos & 7)
            value = (value << 1) | ((byte >> bit) & 1)
            self.pos += 1
        return value

    def ue(self):
        zeros = 0
        while self.u(1) == 0:
            zeros += 1
            if zeros > 32:
                raise ValueError('SPS non valida')
        return (1 << zeros) - 1 + (self.u(zeros) if zeros else 0)

    def se(self):
        value = self.ue()
        return (value + 1) // 2 if value % 2 else -(value // 2)


_HIGH_PROFILES = (100, 110, 122, 244, 44, 83, 86, 118, 128, 138, 139, 134,
                  135)


def _parse_sps(nal):
    """Estrae (larghezza, altezza) da un SPS H.264 senza emulation bytes."""
    reader = _BitReader(nal)
    profile = reader.u(8)
    reader.u(8)                     # constraint flags
    reader.u(8)                     # level_idc
    reader.ue()                     # seq_parameter_set_id

    chroma = 1
    if profile in _HIGH_PROFILES:
        chroma = reader.ue()
        if chroma == 3:
            reader.u(1)
        reader.ue()                 # bit_depth_luma_minus8
        reader.ue()                 # bit_depth_chroma_minus8
        reader.u(1)                 # qpprime_y_zero_transform_bypass
        if reader.u(1):             # seq_scaling_matrix_present
            sizes = (16, 64, 64) if chroma == 3 else (16, 64)
            for size in sizes:
                if reader.u(1):
                    last = 8
                    nxt = 8
                    for _ in range(size):
                        if nxt:
                            nxt = (last + reader.se() + 256) % 256
                        last = nxt if nxt else last

    reader.ue()                     # log2_max_frame_num_minus4
    poc_type = reader.ue()
    if poc_type == 0:
        reader.ue()
    elif poc_type == 1:
        reader.u(1)
        reader.se()
        reader.se()
        for _ in range(reader.ue()):
            reader.se()
    reader.ue()                     # max_num_ref_frames
    reader.u(1)                     # gaps_in_frame_num_value_allowed
    width_mbs = reader.ue() + 1
    height_map = reader.ue() + 1
    frame_mbs_only = reader.u(1)
    if not frame_mbs_only:
        reader.u(1)
    reader.u(1)                     # direct_8x8_inference_flag
    crop = (0, 0, 0, 0)
    if reader.u(1):
        crop = (reader.ue(), reader.ue(), reader.ue(), reader.ue())

    width = width_mbs * 16
    height = (2 - frame_mbs_only) * height_map * 16
    if chroma == 0:
        cux, cuy = 1, 1
    elif chroma == 3:
        cux, cuy = 1, 1
    else:
        cux, cuy = 2, 1
    cux *= 2 if chroma == 1 else 1
    cuy *= (2 - frame_mbs_only)
    width -= (crop[0] + crop[1]) * cux
    height -= (crop[2] + crop[3]) * cuy
    return width, height


def detect_resolution(data):
    """Ricava (larghezza, altezza) dallo SPS H.264 di un segmento MPEG-TS."""
    if not data or not isinstance(data, (bytes, bytearray)):
        return 0, 0
    chunk = bytes(data[:SPS_SCAN_BYTES])
    position = 0
    while True:
        start = chunk.find(b'\x00\x00\x01', position)
        if start < 0:
            return 0, 0
        nal_start = start + 3
        if nal_start < len(chunk) and (chunk[nal_start] & 0x1f) == 7:
            end = chunk.find(b'\x00\x00\x01', nal_start + 1)
            if end < 0 or end > nal_start + 512:
                end = min(len(chunk), nal_start + 512)
            nal = chunk[nal_start:end]
            while nal and nal[-1] == 0:
                nal = nal[:-1]
            if len(nal) >= 4:
                payload = nal[1:]
                clean = bytearray()
                index = 0
                length = len(payload)
                while index < length:
                    if (payload[index] == 0 and index + 2 < length
                            and payload[index + 1] == 0
                            and payload[index + 2] == 3):
                        clean.extend(b'\x00\x00')
                        index += 3
                    else:
                        clean.append(payload[index])
                        index += 1
                try:
                    width, height = _parse_sps(bytes(clean))
                    if (64 <= width <= 8192 and 64 <= height <= 8192
                            and width * height >= 40000):
                        return width, height
                except Exception:
                    pass
        position = start + 3


def quality_label(width, height):
    """Etichetta leggibile della risoluzione video."""
    if not width or not height:
        return ''
    if height >= 2160:
        return '4K (2160p)'
    if height >= 1080:
        return 'Full HD (1080p)'
    if height >= 720:
        return 'HD (720p)'
    if height >= 576:
        return 'SD (576p)'
    return 'SD (%dp)' % height


def learn_segment(data):
    """Scansiona un segmento decodificato e memorizza la qualita' video."""
    with _LOCK:
        if _STATE['quality'] or _STATE['scan_tries'] >= MAX_SCAN_TRIES:
            return _STATE['quality']
        _STATE['scan_tries'] += 1

    width, height = detect_resolution(data)
    if not width or not height:
        return ''

    label = quality_label(width, height)
    channel = ''
    with _LOCK:
        if not _STATE['quality']:
            _STATE['width'] = width
            _STATE['height'] = height
            _STATE['resolution'] = '%dx%d' % (width, height)
            _STATE['quality'] = label
            channel = _STATE['channel'] or 'live'
        else:
            label = _STATE['quality']
    _log('debug', '%s: qualita video rilevata %dx%d (%s)'
         % (channel, width, height, label))
    return label
