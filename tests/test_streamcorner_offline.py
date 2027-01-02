# -*- coding: utf-8 -*-
"""Test offline per StreamCorner: transport, filtro LIVE e cache scaduta.

I fixture di richiesta/risposta sono catturati dal worker del sito e servono
a verificare che il transport cifrato e la decodifica restino allineati.
"""
import base64
import hashlib
import json
import os
import shutil
import struct
import sys
import tempfile
import time
import types
import unittest
import zlib

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO not in sys.path:
    sys.path.insert(0, REPO)

PROFILE = tempfile.mkdtemp(prefix='s4me-sc-test-')


def _translate_path(path):
    path = str(path)
    if path.startswith('special://profile'):
        return os.path.join(PROFILE, path[len('special://profile/'):])
    if path.startswith('special://home'):
        return os.path.join(PROFILE, path[len('special://home/'):])
    return path


def _stub_module(name, **attrs):
    mod = types.ModuleType(name)
    for key, value in attrs.items():
        setattr(mod, key, value)
    sys.modules[name] = mod
    return mod


if 'xbmc' not in sys.modules:
    _stub_module(
        'xbmc', translatePath=_translate_path, log=lambda *a, **k: None,
        LOGINFO=1, LOGERROR=4, LOGWARNING=3, LOGDEBUG=2,
        KodiStub=lambda *a, **k: None, getCondVisibility=lambda *a: False,
        getInfoLabel=lambda *a: '', executebuiltin=lambda *a: None,
        getLanguage=lambda *a: 'en', getSkinDir=lambda *a: 'skin',
        validatePath=lambda p: p, makeLegalFilename=lambda p, **k: p,
        sleep=lambda *a: None, Player=lambda: None, Monitor=lambda: None,
        AbortRequested=lambda: False)
    _stub_module(
        'xbmcvfs', translatePath=_translate_path,
        exists=lambda p: os.path.exists(p),
        mkdir=lambda p: os.makedirs(p, exist_ok=True),
        mkdirs=lambda p: os.makedirs(p, exist_ok=True),
        delete=lambda p: None, File=lambda *a, **k: None)

    class _Dialog(object):
        def ok(self, *a, **k):
            pass

        def notification(self, *a, **k):
            pass

    class _Addon(object):
        def getAddonInfo(self, key):
            if key == 'Path':
                return REPO
            if key == 'Profile':
                return PROFILE
            return '1.0.0'

        def getLocalizedString(self, value):
            return str(value)

        def getSetting(self, key):
            return ''

        def setSetting(self, key, value):
            return None

    _stub_module('xbmcaddon', Addon=lambda *a, **k: _Addon())
    _stub_module('xbmcgui', Dialog=_Dialog, ListItem=object, Window=object)
    _stub_module(
        'xbmcplugin', addDirectoryItem=lambda *a, **k: None,
        endOfDirectory=lambda *a, **k: None,
        setResolvedUrl=lambda *a, **k: None,
        addSortMethod=lambda *a, **k: None)

from platformcode import config  # noqa: E402

config.set_setting = lambda *a, **k: None
config.get_setting = lambda name, *a, **k: (
    1 if name == 'info_language' else (False if name == 'debug' else ''))

import channels.streamcorner as sc  # noqa: E402
import channels.timstreams as ts  # noqa: E402


# Frame di richiesta generato dal worker con:
# Date.now = 1767000000000, getRandomValues = 01..08 poi 01..0c, provider ADMIN.
DETERMINISTIC_REQUEST_HEX = '534302038d32ae250102030405060708090a0b0c0e3dbd55e7734dd68047b0c07c23ce202a27610f0571b50df727aeba42de058f64d64de5b16300c6951939426adc7c245f2d3698b98f1bac1dfc7806112f3335ff713e479b700563cf606afcc5fdf841cad130b423dfabbcf63303499cf26d339a7d0f962dfa2756063098ed15e77b335cafef841ad0f9d1cb9a871ea1fa2e61b3cbb12da236e015735d02b1bf44e4d452e2aebb2feb85a88e35c9ab375114e530b718acdfced3e48a6bae528f50741f0eef93000000a3'

# Coppia richiesta/risposta catturata dal sito (provider admin e nfl).
CAPTURE_FIXTURES = {
    'admin': {
        'request_hex': '534302038d32ae25d47b21097d9d87d41ed0ada7b860db917d8cb7a7a306b1beafcbbf07af9be105f0662d7f9ddf29f0d39e9fa43fa5f46c487b8be658c6f1ce86337a037e782f1cba9ca49caeb4ec9eea00e6a2f5a113d5278ef41d01527c3ec59003247039fdd8d86949df7a0f40b9249834225c4e9805a4d29fd110a2defdd5f53eac4cb2c6fdfacae829f3d29d2203e5478eae467736ab9ed88c2b8402fb6bc06ab9a4f82e228aa881051f8e8222571755d0b7f7824a99d895cb6c0febede2f0ae20088f2f000000a3',
        'response_b64': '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',
        'count': 3,
        'first_name': 'Family Guy',
    },
    'nfl': {
        'request_hex': '534302038d32ae25081e372b32ad1b4442fcf5da94a4f7ec5e07ac762400c4c8cc8177535c06c19f262283908f039d3c0554ef22cfa591f22620abd2a5278daff211dda2b426c4cbc0f6cceab1b1d1981c14718731f2366c8404aa38bc863467b93a786af4cf7e7b5ee227cd02eb32eabbd11c0bb9857c30596314acbeb2acc5e8d1f58a69264b91f75de63d89138375082fcddca0989a87bdb9a5192b56d6b1160722e5346305145caee12d762023e6552c69d786fa83fe8adf1f927e3052d26639b4c792000000a1',
        'response_b64': 'U0MCA1PngqUOVieZXG4ybcKcsz3jSYIOZRSNIpRhNLLBGFlH1kK1zPDpGYf/IEmtuVDg8vHRQ7Gmv6wI+msnqvDxKdrzgQ5MN+a3oK0W6XyD8tzADwdSl5dn03wFoKD0CAah8I84yEBIIL7QHcgVVxIq6lymNWB9nlOM7Xq17AJuBRu4gdoTH5GUwJhyQ0Kr1lmVdvCiEryYaBsxUnSuE3c2SP0LoVeRCfNjKhCvww2VvWGcXnq244s5ju8FTi646gnpaHqaI1BjImAzn8jJta0Nu1QVUd5JWXseZubUjFX6XroMNfGVr21kmiMyghoe5AmwTTrKDFA2mB5SVdo4Mx0tpluElabqPcJ14AaOdxO4CIRLCvJxhTJQ3PIuStmYeLd8psumhe9t9DZcSmNJfwazv1DMSDuvDr9RM7O7NNPOIRep3Ok8PDvW1gvJI8YG9kd60c1KzgDay/ONrz5iPrhOzJZmPYhsRL/ZTQFU6PMOAaK1shTiy0ofjzUZWVXKA65I6KFHzppVZ8cxJPAQkXhmiQjjiECrsnLikMGU4g6LGIc8ttzT5c1L5zbJ9J2suY8JjEf20qA3lF0vOgZt/mtnjDKyG3SUg33Mm/g26h+dyJZ2uVBqAkMHXIVVf91w/+28TBJl9xi1cpfOPL+rV+PjpeNXcqsKpw/nS3Y8hPzJNh0IQVb37w8l2FNEDpm2tKRIOxVdl5VcmTSbe4YvvfjC+UWwrrA7F/ZuOJWEtIDO5qshkVT1H+hER/X2iokl5d39nCefICJBbjUwy5aF/9VtEgiFhR4+wTqnfG0LeniwC77bwOrdqF/xY/aikBp0wu1kLtPP1JFoEnGqE3qnS4hcYFk1Zl9YF4g+XFRl8w6kIiPvy/cWAAACcw==',
        'count': 1,
        'first_name': 'NFL Network',
    },
}


# WebP SHALP01 minimale (4 pacchetti TS da 188 byte) costruito con la stessa
# chiave/keystream del segmento reale seg0.bin di edgestream3.pro.
SHALP_WEBP_B64 = (
    'UklGRkgDAABXRUJQVlA4WAoAAAAQAAAAAAAAAAAAQUxQSBgDAAAAy9aZLbHylFRuBon7g/ZmoZyZ'
    'lr+nImfXPCdMTpZs6q1HmxBEU3YCNdBbpG/ycYYOqm2n2+9kNoe3Xue9mf8RW5p9Mp0fLpvdDIxgF'
    'IAMnAqGaWJu35wYXTPMrBdfaDTpvhzeDkmwyH77tomWLg0K3A10KJzeI8mbxNEfuGFVQE3GgA5ho'
    'ddAYQzrSzAYfYaxSgrru/kyOsdcoNb5QaOYesd16BqYZX34ZcS8w2lmJZASHpj8p65I7DW33mTTsS'
    'qWbcFaAeieVVOrAc95Ugpu10wSDPbiqvjDs8ozMcoj9LKiNE9/q6us0qG3ka2YHpyMqQ+g956lvq75'
    'IcZ4+4qafX7Z78ifyCDCX4mrZVX3KQ/HgSa2mpyACH8puu3vAzlvO+/jh8bOUOcUTJXiwIAcQ7SBP'
    'NbTuffCuWL6RmhzadMWphqbUtVboXQWXuR4Zxwb3hcP0ojujpZsjdsuDj+oJ9LnCbKD0xPjQHc0BsB'
    'xmx7Cus+EkHbRLCms9tdAYUCbLecg+Xc8GMCLAifD9VhdtW7c4ewqIXBB7694xWSPZRD8ESi5Bvg2'
    'vNPhhBLcPnXr2uMjup0bi/f4gWHwY/vKZ362pOQ1voNg2vgx7GvlrdK2Uiyb0cw899sIScR2NoJXO'
    'JjKXazXADoP5bKG2nMPLivNdRIl52f2iRVO8L9nJDvpNezP76YH49bQGQBR+lyGPmMVA7Qq45M9eH'
    'LDQYbHn2fC8WnUpZ1NBOXiH7ShTCa+hYEewRwQODOniivhd6NUz6OpvmpR0vzg4j+3rI65zKv5Eqn'
    'F4RfNEUuoBks8JfbHqeS4mMkpA7rqXo4gF9+acjIqDZSVN0WRlGal/kSFSgjf1cxrS8tH4OY9Rqt5'
    'G5RBK1kAnw5Rl451txstxbyt4jIup4fm1e9WJcMrmmEuVoKJvrNfyFnr3fv3g31fYcRSKzQjYx0kV'
    'V/EzjTDMBsZi89Q7WOze3BlXarysOoiGcTehHqdb1NDv4lRbMPuB5uAmSAE1mfkLFLRvEapIGsR1L'
    '5fYIIKyihCN6dVufwLkQAAAAAAAABWUDggCgAAAAAAAAAAAAAAAAA='
)
SHALP_WEBP_SHA256 = '8fe7f79e48727920440ffae5f32d983fa344f42af5127dd2d8dd9b85ea2ef625'

PLAY2_EMBED = (
    'https://play2.gomoon.live.getsugatensho.sbs/mpegts?p='
    'szo2thdymgqzhetsk5mvc2lcscaibfc5m5oy5d4nubwgs5ssmjmjvjeymvsvytl6kvvgvduprwqjy'
    '6fjmjqvnf2pjvlizc26l2akfi5jr2vkdd3jpfquxe44ucuzo2tjljt2q55esgqlvhuntso3syddj6j'
    'jrgstkvlgreutvvozq'
)
PLAY2_FLV = 'https://stream-cdn-iad3.vaughnsoft.net:443/play/live_crab.flv'

CDN_INDEX_SAMPLE = {
    'schema_version': 1,
    'stream_id': '89ec8e1f21fbe82e684e27ebccb77b1f',
    'epoch': '1798289427',
    'target_duration': 4,
    'segments': [
        {'id': '10.ts', 'sn': 10, 'cc': 0, 'duration': 4,
         'pts': 1000, 'url': 'https://cdn.example/a.image?sig=1'},
        {'id': '11.ts', 'sn': 11, 'cc': 0, 'duration': 3.5,
         'pts': 5000, 'url': 'https://cdn.example/b.image?sig=2'},
        {'id': 'skip.ts', 'sn': 12, 'cc': 1, 'duration': 4,
         'pts': None, 'url': 'https://cdn.example/skip.image'},
        {'id': '13.ts', 'sn': 13, 'cc': 1, 'duration': 4.004,
         'pts': 9000, 'url': 'https://cdn.example/c.image?sig=3'},
    ],
}


def _request_context(frame, provider):
    """Estrae il contesto della richiesta dal frame catturato."""
    total = int.from_bytes(frame[-4:], 'big')
    half = total >> 1
    assert len(frame) == 40 + total
    nonce = frame[8:20]
    sealed = (frame[20:28] + frame[28 + half:36 + half] +
              frame[28:28 + half] + frame[36 + half:-4])
    inner = sc._crypt(nonce, b'\x00' * 32, sealed, 0, 1)
    guard, iv, cipher = inner[4:16], inner[16:24], inner[24:]
    check = hashlib.sha256(
        sc._INNER_KEY + iv + cipher + sc._GUARD).digest()[:12]
    assert guard == check
    plain = sc._xor(
        cipher, sc._salsa20_12_stream(sc._INNER_KEY, iv, len(cipher)))
    token, provider_plain, bucket = json.loads(plain.decode('utf-8'))
    assert token == sc._TOKEN.decode('utf-8')
    assert provider_plain == provider
    return {
        'body': frame,
        'token': sc._TOKEN,
        'provider': provider.encode('utf-8'),
        'bucket': bucket,
        'iv': iv,
    }


class StreamCornerOfflineTest(unittest.TestCase):
    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(PROFILE, ignore_errors=True)

    def test_request_frame_matches_worker_fixture(self):
        orig_urandom, orig_time = sc.os.urandom, sc.time.time
        seqs = iter([bytes(range(1, 9)), bytes(range(1, 13))])
        sc.os.urandom = lambda n: next(seqs)
        sc.time.time = lambda: 1767000000.0
        try:
            body, ctx = sc._build_body('ADMIN')
        finally:
            sc.os.urandom, sc.time.time = orig_urandom, orig_time
        self.assertEqual(body.hex(), DETERMINISTIC_REQUEST_HEX)
        self.assertEqual(ctx['provider'], b'admin')
        self.assertEqual(ctx['bucket'], 5890000)

    def test_captured_responses_decode(self):
        for provider, fixture in CAPTURE_FIXTURES.items():
            frame = bytes.fromhex(fixture['request_hex'])
            raw = base64.b64decode(fixture['response_b64'])
            ctx = _request_context(frame, provider)
            parsed = sc._decode(raw, ctx)
            self.assertIsInstance(parsed, list)
            self.assertEqual(len(parsed), fixture['count'])
            name = (parsed[0].get('event_name') or
                    parsed[0].get('name') or '')
            self.assertEqual(name, fixture['first_name'])

    def test_site_live_filter_matches_site_rules(self):
        # 12/29/26 07:00 AM ET == 12:00 UTC == epoch 1798545600.
        start = 1798545600
        now = start + 26 * 60
        live247 = {
            'event_name': 'Family Guy', 'time_et': 'LIVE',
            'category': '24/7 STREAMS',
        }
        self.assertTrue(sc._site_is_live(live247, now))
        self.assertEqual(sc._home_status(live247, now), 'live')

        # end_time del provider ignorato: decide l'inizio (finestra 12600s).
        basket = {
            'event_name': 'Macau Hou Chon vs Busan KCC Egis',
            'time_et': '12/29/26 07:00AM ET', 'start_time': start,
            'end_time': start + 60,
        }
        self.assertTrue(sc._site_is_live(basket, now))
        self.assertTrue(sc._site_is_live(basket, start - 30))   # -60s grazia
        self.assertFalse(sc._site_is_live(basket, start - 120))
        self.assertTrue(sc._site_is_live(basket, start + 12600))
        self.assertFalse(sc._site_is_live(basket, start + 12601))

        future = {
            'event_name': 'World Darts Championship',
            'time_et': '12/29/26 02:00PM ET',
        }
        self.assertFalse(sc._site_is_live(future, now))
        self.assertEqual(sc._home_status(future, now), 'soon')

        self.assertFalse(sc._site_is_live(
            {'time': 'Final', 'game_status': 'Final'}, now))
        self.assertTrue(sc._site_is_live(
            {'game_status': 'Q2'}, now))
        self.assertTrue(sc._site_is_live({'live': True}, now))
        avail = {
            'availability': {
                'offerStartTs': (now - 60) * 1000,
                'offerEndTs': (now + 60) * 1000,
            },
        }
        self.assertTrue(sc._site_is_live(avail, now))
        avail['availability']['offerEndTs'] = (now - 60) * 1000
        self.assertFalse(sc._site_is_live(avail, now))

    def test_old_stale_cache_is_not_used(self):
        cache_dir = tempfile.mkdtemp(prefix='s4me-sc-cache-', dir=PROFILE)
        saved = (sc._CACHE_DIR['path'], sc._FAIL_CACHE['ts'],
                 sc._build_body)
        try:
            sc._CACHE_DIR['path'] = cache_dir
            sc._build_body = lambda *a, **k: (b'', {})
            sc._cache_write('list_nfl', [{'event_name': 'NFL Network'}])
            path = sc._cache_file('list_nfl')
            old = time.time() - sc._STALE_MAX_AGE - 3600
            os.utime(path, (old, old))
            sc._FAIL_CACHE['ts'] = time.time()
            self.assertIsNone(sc._provider('nfl'))
        finally:
            sc._CACHE_DIR['path'], sc._FAIL_CACHE['ts'], sc._build_body = saved

    def test_shalp_webp_decoder(self):
        raw = base64.b64decode(SHALP_WEBP_B64)
        decoded = sc.pngsegment.decode_segment(raw)
        self.assertEqual(len(decoded), 752)
        self.assertEqual(decoded[0], 0x47)
        self.assertEqual(zlib.crc32(decoded) & 0xffffffff, 0x7b5bdda7)
        self.assertEqual(hashlib.sha256(decoded).hexdigest(), SHALP_WEBP_SHA256)

        # Un CRC errato non deve produrre spazzatura: si restituisce l'originale.
        broken = bytearray(raw)
        broken[-30] ^= 0xff
        self.assertEqual(sc.pngsegment.decode_segment(bytes(broken)),
                         bytes(broken))

    def test_png_with_appended_ts_decoder(self):
        def chunk(kind, payload):
            crc = zlib.crc32(kind + payload) & 0xffffffff
            return (struct.pack('>I', len(payload)) + kind + payload +
                    struct.pack('>I', crc))

        ihdr = struct.pack('>IIBBBBB', 1, 1, 8, 6, 0, 0, 0)
        scanline = b'\x00' + b'\x00' * 4
        header = (b'\x89PNG\r\n\x1a\n' + chunk(b'IHDR', ihdr) +
                  chunk(b'IDAT', zlib.compress(scanline)))
        packets = b''.join(
            b'\x47' + bytes([index]) * 187 for index in range(6))
        iend = chunk(b'IEND', b'')
        # PNG 1x1 fittizio: il TS e' accodato dopo i chunk e prima di IEND.
        raw = header + packets + iend
        decoded = sc.pngsegment.decode_segment(raw)
        self.assertEqual(decoded, packets)

    def test_timstreams_stale_limit_and_update(self):
        with ts._LIVE_LOCK:
            saved_target = ts._LIVE['target']
        try:
            ts._LIVE['target'] = 4.0
            self.assertEqual(ts._live_stale_limit(), 8.0)
            ts._LIVE['target'] = 6.0
            self.assertEqual(ts._live_stale_limit(), 12.0)
        finally:
            ts._LIVE['target'] = saved_target

        now = time.time()
        with ts._LIVE_LOCK:
            saved = dict(ts._LIVE)
            ts._LIVE.update({
                'busy': False, 'last_try': 0.0, 'last_full': now,
                'changed_at': now, 'started_at': now, 'target': 4.0,
                'failures': 0, 'full_busy': False, 'full_retry': 0,
                'generation': 1,
            })
        with ts._TICKET_LOCK:
            saved_ticket = dict(ts._TICKET)
            ts._TICKET.update({'url': 'https://example.invalid/p/x',
                               'referer': 'https://example.invalid/'})
        saved_refresh = ts._refresh_stream
        ts._refresh_stream = lambda gen=None: None
        try:
            ts._live_update()
            self.assertEqual(ts._LIVE['failures'], 1)
            self.assertFalse(ts._LIVE['busy'])
        finally:
            ts._refresh_stream = saved_refresh
            with ts._LIVE_LOCK:
                ts._LIVE.clear()
                ts._LIVE.update(saved)
            with ts._TICKET_LOCK:
                ts._TICKET.clear()
                ts._TICKET.update(saved_ticket)

    def test_cdn_index_playlist_builder(self):
        text = sc._cdn_playlist_from_index(json.dumps(CDN_INDEX_SAMPLE))
        lines = text.splitlines()
        self.assertEqual(lines[:5], [
            '#EXTM3U',
            '#EXT-X-VERSION:3',
            '#EXT-X-TARGETDURATION:4',
            '#EXT-X-MEDIA-SEQUENCE:10',
            '#EXT-X-DISCONTINUITY-SEQUENCE:0',
        ])
        self.assertIn('#EXTINF:3.5,', lines)
        self.assertIn('#EXT-X-DISCONTINUITY', lines)
        self.assertNotIn('https://cdn.example/skip.image', text)
        urls = sc.hlsplaylist.segments(text, 'https://edgestream3.pro/index.json')
        self.assertEqual(urls, [
            'https://cdn.example/a.image?sig=1',
            'https://cdn.example/b.image?sig=2',
            'https://cdn.example/c.image?sig=3',
        ])

    def test_supported_and_blocked_embed_hosts(self):
        self.assertTrue(sc._source_supported(
            {'embed_url': 'https://streamec.st/embed/ch65.php'}))
        self.assertTrue(sc._source_supported(
            {'embed_url': 'https://edgestream3.pro/sh/access/x.json'}))
        self.assertTrue(sc._source_supported({'embed_url': PLAY2_EMBED}))
        self.assertFalse(sc._source_supported(
            {'embed_url': 'https://amazon.com.getsugatensho.sbs/amzn.html'}))
        self.assertFalse(sc._source_supported(
            {'embed_url': 'https://sportsembed.getsugatensho.sbs/x'}))
        self.assertFalse(sc._source_supported(
            {'embed_url': 'https://taifood-blog.asia/embed/1'}))
        self.assertFalse(sc._source_supported(
            {'embed_url': 'https://104game.click/embed/1'}))

        streams = sc._streams([{'embed_url': PLAY2_EMBED}])
        self.assertEqual(len(streams), 1)
        self.assertEqual(streams[0]['url'], PLAY2_FLV)
        self.assertEqual(streams[0]['embed'], PLAY2_EMBED)
        streams = sc._streams([
            {'embed_url': 'https://streamec.st/embed/ch65.php'}])
        self.assertEqual(len(streams), 1)
        self.assertEqual(streams[0]['url'],
                         'https://streamec.st/embed/ch65.php')

    def test_play2_token_resolves_without_fetch(self):
        config = sc._decode_token(PLAY2_EMBED.split('p=', 1)[1])
        self.assertEqual(config.get('stream_url'), PLAY2_FLV)

        def _fail(*args, **kwargs):
            raise AssertionError('non deve scaricare la pagina play2')

        saved = sc._fetch_text
        sc._fetch_text = _fail
        try:
            resolved = sc._resolve_embed(PLAY2_EMBED)
        finally:
            sc._fetch_text = saved
        self.assertIsNotNone(resolved)
        media, referer, origin = resolved
        self.assertEqual(media, PLAY2_FLV)
        self.assertEqual(origin,
                         'https://play2.gomoon.live.getsugatensho.sbs')
        self.assertIn('play2.gomoon.live.getsugatensho.sbs', referer)

    def test_edgestream_embed_resolves_to_cdn_index(self):
        cdn_url = ('https://edgestream3.pro/sh/access/token/cdn/hls/'
                   'mlkijfezag65.json')
        page = ('<html><script src="cdn-delivery.js"></script>'
                'const cdnUrl = "%s";'
                'new CdnDelivery({edgeUrl: "https://edgestream3.pro/x.m3u8",'
                ' cdnUrl});</script></html>' % cdn_url)

        def fake_fetch(url, referer, timeout=15):
            if url.startswith('https://streamec.st/'):
                return '<iframe src="//embedcenter.st/embed/ch65.php"></iframe>'
            if url.endswith('/embed/ch65.php'):
                return ('<iframe src="//embedcenter.st/embed/'
                        'hls_co.php?stream=mlkijfezag65"></iframe>')
            if 'hls_co.php' in url:
                return page
            return ''

        saved = sc._fetch_text
        sc._fetch_text = fake_fetch
        try:
            resolved = sc._resolve_embed(
                'https://streamec.st/embed/ch65.php')
        finally:
            sc._fetch_text = saved
        self.assertIsNotNone(resolved)
        media, referer, origin = resolved
        self.assertEqual(media, cdn_url)
        self.assertEqual(origin, 'https://embedcenter.st')
        self.assertEqual(referer, 'https://embedcenter.st/')

    def test_cdn_proxy_playlist_cache(self):
        class _Response(object):
            content = json.dumps(CDN_INDEX_SAMPLE).encode('utf-8')
            text = content.decode('utf-8')
            url = ('https://edgestream3.pro/sh/access/token/cdn/hls/'
                   'mlkijfezag65.json')

            def raise_for_status(self):
                pass

        saved_proxy = dict(sc._PROXY)
        saved_playlist = dict(sc._PLAYLIST)
        saved_get = sc._http_get
        sc._http_get = lambda *a, **k: _Response()
        sc._PROXY.update({
            'media_url': '',
            'cdn_url': _Response.url,
            'referer': 'https://embedcenter.st/',
        })
        sc._PLAYLIST.update({'text': '', 'base': '', 'fetched': 0.0})
        sc._DURATIONS.clear()
        try:
            text, base = sc._proxy_fetch_playlist(force=True)
            self.assertEqual(base, _Response.url)
            self.assertIn('#EXT-X-MEDIA-SEQUENCE:10', text)
            self.assertEqual(sc._DURATIONS.get(
                'https://cdn.example/c.image?sig=3'), 4.004)
        finally:
            sc._http_get = saved_get
            sc._PROXY.clear()
            sc._PROXY.update(saved_proxy)
            sc._PLAYLIST.clear()
            sc._PLAYLIST.update(saved_playlist)
            sc._DURATIONS.clear()


if __name__ == '__main__':
    unittest.main()
