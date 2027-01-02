# -*- coding: utf-8 -*-
# ------------------------------------------------------------
# Decodifica dei segmenti HLS "mimetizzati" in PNG
# ------------------------------------------------------------
#
# Alcuni provider servono i segmenti MPEG-TS dentro un PNG (i byte del video
# sono i pixel dell'immagine). Formati osservati finora:
#
#   - KWP1:     header "KWP1" + lunghezza (4 byte) + TS nei pixel
#   - TS:       TS diretto nei pixel (primo byte 0x47)
#   - TIKTIKPX: header "TIKTIKPX" + 4 byte + gzip(TS)   (TikTok CDN)
#   - SHALP01:  WebP con chunk ALPH grezzo; il TS e' cifrato con un
#               generatore SplitMix64 e protetto da CRC32 (edgestream3.pro)
#
# La funzione decode_segment() restituisce sempre dati pronti per il player:
# MPEG-TS se il segmento era un PNG/WebP, altrimenti il contenuto originale.
# ------------------------------------------------------------

import gzip
import struct
import zlib
from io import BytesIO

# Se sul dispositivo è disponibile Pillow (C) lo usiamo: la decodifica PNG
# passa da ~0.5s a pochi millisecondi. Altrimenti usiamo il decoder interno.
_PIL_IMAGE = None
_PIL_CHECKED = False

# Magic dei container che possono avvolgere il TS dentro i pixel.
_TIKTOK_MAGIC = b'TIKTIKPX'
_GZIP_MAGIC = b'\x1f\x8b\x08'

# Formato SHALP01 (edgestream3.pro): header cifrato + TS cifrato nel chunk
# ALPH di un WebP. Il cifrario e' un generatore SplitMix64 a quattro parole;
# il keystream avanza di 8 byte alla volta e non copre i 16 byte della chiave.
_SHALP_MAGIC = b'SHALP01\n'
_MASK64 = (1 << 64) - 1
_SHALP_CONST = (
    0x9e3779b97f4a7c15,
    0x3c6ef372fe94f82a,
    0xdaa66d2c7ddf743f,
    0x78dde6e5fd29f054,
)


def _pil_image():
    global _PIL_IMAGE, _PIL_CHECKED
    if not _PIL_CHECKED:
        _PIL_CHECKED = True
        try:
            from PIL import Image
            _PIL_IMAGE = Image
        except Exception:
            _PIL_IMAGE = None
    return _PIL_IMAGE


def backend():
    """Nome del decoder usato ("pillow" o "python"). Utile nei log."""
    return 'pillow' if _pil_image() is not None else 'python'


def _pil_payload(Image, data):
    image = Image.open(BytesIO(data))
    try:
        tobytes = getattr(image, 'tobytes', None)
        if tobytes is None:
            tobytes = image.tostring
        return tobytes()
    finally:
        try:
            image.close()
        except Exception:
            pass


def _byte(buf, index):
    return buf[index]


def _unfilter_png(data, width, height, bpp):
    """Annulla i filtri PNG riga per riga (solo Python: niente dipendenze)."""
    stride = width * bpp
    output = bytearray(height * stride)
    previous = None
    position = 0
    rng = range

    for row_index in rng(height):
        filter_type = _byte(data, position)
        position += 1
        row = bytearray(data[position:position + stride])
        position += stride
        offset = row_index * stride

        if filter_type == 0:
            output[offset:offset + stride] = row
            previous = row

        elif filter_type == 1:
            dest = row
            for index in rng(bpp, stride):
                dest[index] = (dest[index] + dest[index - bpp]) & 255
            output[offset:offset + stride] = dest
            previous = dest

        elif filter_type == 2:
            dest = row
            if previous is not None:
                dest = bytearray(
                    (value + up) & 255 for value, up in zip(dest, previous)
                )
            output[offset:offset + stride] = dest
            previous = dest

        elif filter_type == 3:
            dest = row
            if previous is None:
                previous = bytearray(stride)
            for index in rng(min(bpp, stride)):
                dest[index] = (dest[index] + (previous[index] >> 1)) & 255
            for index in rng(bpp, stride):
                dest[index] = (
                    dest[index] + ((dest[index - bpp] + previous[index]) >> 1)
                ) & 255
            output[offset:offset + stride] = dest
            previous = dest

        elif filter_type == 4:
            dest = row
            if previous is None:
                previous = bytearray(stride)
            for index in rng(min(bpp, stride)):
                dest[index] = (dest[index] + previous[index]) & 255
            for index in rng(bpp, stride):
                left = dest[index - bpp]
                up = previous[index]
                up_left = previous[index - bpp]
                estimate = left + up - up_left
                dist_left = abs(estimate - left)
                dist_up = abs(estimate - up)
                dist_up_left = abs(estimate - up_left)
                if dist_left <= dist_up and dist_left <= dist_up_left:
                    predictor = left
                elif dist_up <= dist_up_left:
                    predictor = up
                else:
                    predictor = up_left
                dest[index] = (dest[index] + predictor) & 255
            output[offset:offset + stride] = dest
            previous = dest

        else:
            raise ValueError('filtro PNG non supportato: %d' % filter_type)

    return bytes(output)


def _trim_ts(payload):
    """Riduce un payload TS alla lunghezza multipla di 188 byte."""
    if not payload or _byte(payload, 0) != 0x47:
        return payload
    end = (len(payload) // 188) * 188
    while end >= 376 and (
        _byte(payload, end - 188) != 0x47
        or _byte(payload, end - 376) != 0x47
    ):
        end -= 188
    return payload[:end] if end > 0 else payload


def _unwrap_tiktok(payload):
    """Estrae il TS dal container TIKTIKPX (header + gzip)."""
    if not payload.startswith(_TIKTOK_MAGIC):
        return payload
    # L'header e' di 12 byte; cerchiamo comunque il magic gzip nei primi byte
    # per non dipendere da una dimensione fissa.
    start = payload.find(_GZIP_MAGIC, len(_TIKTOK_MAGIC), 64)
    if start < 0:
        return payload
    try:
        return gzip.decompress(payload[start:])
    except Exception:
        return payload


def _shalp_mix(value):
    value &= _MASK64
    value = ((value ^ (value >> 30)) * 0xbf58476d1ce4e5b9) & _MASK64
    value = ((value ^ (value >> 27)) * 0x94d049bb133111eb) & _MASK64
    return (value ^ (value >> 31)) & _MASK64


def _shalp_state(x, y):
    constants = _SHALP_CONST
    return (
        _shalp_mix((x + constants[0]) & _MASK64)
        ^ _shalp_mix((y + constants[0]) & _MASK64),
        _shalp_mix((x + constants[1]) & _MASK64)
        ^ _shalp_mix((y + constants[1]) & _MASK64),
        _shalp_mix((x + constants[2]) & _MASK64)
        ^ _shalp_mix((y + constants[2]) & _MASK64),
        _shalp_mix((x + constants[3]) & _MASK64)
        ^ _shalp_mix((y + constants[3]) & _MASK64),
    )


def _shalp_xor(data, state):
    """Decifra data continuando lo stato del generatore (restituisce stato)."""
    s0, s1, s2, s3 = state
    length = len(data)
    output = bytearray(length)
    pack = struct.pack
    mask = _MASK64
    position = 0

    while position + 8 <= length:
        word = (s1 * 5) & mask
        word = ((word << 7) | (word >> 57)) & mask
        word = (word * 9) & mask
        block = pack('<Q', word)
        output[position] = data[position] ^ block[0]
        output[position + 1] = data[position + 1] ^ block[1]
        output[position + 2] = data[position + 2] ^ block[2]
        output[position + 3] = data[position + 3] ^ block[3]
        output[position + 4] = data[position + 4] ^ block[4]
        output[position + 5] = data[position + 5] ^ block[5]
        output[position + 6] = data[position + 6] ^ block[6]
        output[position + 7] = data[position + 7] ^ block[7]

        mixed = s0 ^ s2
        next1 = mixed ^ s1
        combined = s1 ^ s3
        next3 = ((combined << 45) | (combined >> 19)) & mask
        next2 = mixed ^ ((s1 << 17) & mask)
        next0 = s0 ^ combined
        s0, s1, s2, s3 = next0, next1, next2, next3
        position += 8

    if position < length:
        word = (s1 * 5) & mask
        word = ((word << 7) | (word >> 57)) & mask
        word = (word * 9) & mask
        block = pack('<Q', word)
        for offset in range(length - position):
            output[position + offset] = data[position + offset] ^ block[offset]

    return bytes(output), (s0, s1, s2, s3)


def _decode_shalp_alpha(chunk):
    """Estrae il TS da un chunk ALPH WebP con payload SHALP01."""
    if len(chunk) < 49 or chunk[0] != 0:
        # 0 = ALPH non compresso; gli altri metodi richiederebbero un decoder
        # WebP (lossless) che non serve per questo provider.
        return None
    payload = chunk[1:]
    x = struct.unpack_from('<Q', payload, 16)[0]
    y = struct.unpack_from('<Q', payload, 24)[0]

    state = _shalp_state(x, y)
    header, state = _shalp_xor(payload[:16], state)
    if header[:8] != _SHALP_MAGIC:
        return None
    length, checksum = struct.unpack('>II', header[8:16])
    if not length or 32 + length > len(payload):
        return None

    body, _state = _shalp_xor(payload[32:32 + length], state)
    if (zlib.crc32(body) & 0xffffffff) != checksum:
        return None
    return body


def _extract_embedded_ts(data):
    """Estrae un MPEG-TS accodato a un PNG fittizio (header + IEND).

    Alcuni provider antepongono al segmento un PNG valido di 1x1 pixel: i
    pixel non contengono il video, che invece segue i chunk PNG e precede
    l'IEND finale. Cerchiamo una catena di pacchetti con sync 0x47 ogni 188
    byte, così i dati casuali non vengono scambiati per un flusso TS.
    """
    size = len(data)
    if size < 188 * 4:
        return None
    position = data.find(b'\x47')
    while 0 <= position and position + 188 * 4 <= size:
        if (data[position + 188] == 0x47
                and data[position + 376] == 0x47
                and data[position + 564] == 0x47
                and data[position + 752] == 0x47):
            end = position
            while end + 188 <= size and data[end] == 0x47:
                end += 188
            if end - position >= 188 * 4:
                return data[position:end]
        position = data.find(b'\x47', position + 1)
    return None


def _decode_webp_alpha(data):
    """Decodifica un WebP SHALP01 restituendo il TS, o None se non valido."""
    if len(data) < 12 or data[:4] != b'RIFF' or data[8:12] != b'WEBP':
        return None
    position = 12
    size = len(data)
    while position + 8 <= size:
        chunk_type = data[position:position + 4]
        length = struct.unpack_from('<I', data, position + 4)[0]
        start = position + 8
        end = start + length
        if end > size:
            end = size
        if chunk_type == b'ALPH':
            return _decode_shalp_alpha(data[start:end])
        position = start + length + (length & 1)
    return None


def decode_segment(data):
    """Converte un segmento PNG/WebP (KWP1/TS/TIKTIKPX/SHALP01) in MPEG-TS.

    Se il contenuto non e' un formato riconosciuto lo restituisce com'e'.
    """
    if data[:4] == b'RIFF' and data[8:12] == b'WEBP':
        try:
            decoded = _decode_webp_alpha(data)
        except Exception:
            decoded = None
        return decoded if decoded is not None else data

    if not data or data[:4] != b'\x89PNG':
        return data

    position = 8
    width = height = bit_depth = color_type = interlace = 0
    kwln = -1
    idat = []

    while position + 12 <= len(data):
        length = struct.unpack('>I', data[position:position + 4])[0]
        chunk_type = data[position + 4:position + 8]
        start = position + 8
        end = start + length

        if chunk_type == b'IHDR':
            width, height, bit_depth, color_type = struct.unpack(
                '>IIBB', data[start:start + 10]
            )
            interlace = _byte(data, start + 12)
        elif chunk_type == b'kwLn' and length == 4:
            kwln = struct.unpack('>I', data[start:start + 4])[0]
        elif chunk_type == b'IDAT':
            idat.append(data[start:end])
        elif chunk_type == b'IEND':
            break

        position = end + 4

    if bit_depth != 8 or interlace != 0:
        return data

    bpp = {0: 1, 2: 3, 4: 2, 6: 4}.get(color_type)
    if not bpp:
        return data

    payload = None
    Image = _pil_image()
    if Image is not None:
        try:
            payload = _pil_payload(Image, data)
            if not isinstance(payload, (bytes, bytearray)):
                payload = None
        except Exception:
            payload = None

    if payload is None:
        try:
            filtered = zlib.decompress(b''.join(idat))
        except Exception:
            return data

        try:
            payload = _unfilter_png(filtered, width, height, bpp)
        except Exception:
            return data

    if color_type in (4, 6):
        keep = 1 if color_type == 4 else 3
        if keep == 1:
            # Scala di grigi + alpha: teniamo solo la luminanza.
            payload = payload[0::2]
        else:
            # RGBA -> RGB, togliendo il canale alpha con slicing (C-level).
            try:
                stripped = bytearray((len(payload) // bpp) * keep)
                stripped[0::3] = payload[0::4]
                stripped[1::3] = payload[1::4]
                stripped[2::3] = payload[2::4]
                payload = bytes(stripped)
            except (TypeError, ValueError):
                payload = bytes().join(
                    payload[index:index + keep]
                    for index in range(0, len(payload), bpp)
                )

    if 0 <= kwln <= len(payload):
        payload = payload[:kwln]

    if len(payload) >= 8 and payload[:4] == b'KWP1':
        data_length = struct.unpack('>I', payload[4:8])[0]
        if 8 + data_length <= len(payload):
            payload = payload[8:8 + data_length]
    elif payload[:1] == b'\x47':
        payload = _trim_ts(payload)
    elif payload.startswith(_TIKTOK_MAGIC):
        payload = _trim_ts(_unwrap_tiktok(payload))

    if payload[:1] != b'\x47':
        embedded = _extract_embedded_ts(data)
        if embedded is not None:
            return embedded

    return payload
