# -*- coding: utf-8 -*-
# --------------------------------------------------------------------------------
# Scraper tools for reading and processing web elements
# --------------------------------------------------------------------------------

import sys

import re
import time
import urllib.parse as urlparse

# from core import httptools
from platformcode import logger

# Loaded lazily: core.entities is a ~2200-line dictionary and many code paths
# never need it.
html5 = None

# Regexes compiled once at import instead of on every call.
_RE_HTML_COMMENT = re.compile("<!--.*?-->", re.DOTALL)
_RE_HTML_COMMENT2 = re.compile("<!--[^-]+-->", re.DOTALL)
_RE_BR = re.compile("<br[^>]*>", re.DOTALL)
_RE_SCRIPT = re.compile("<script.*?</script>", re.DOTALL)
_RE_OPTION = re.compile("<option[^>]*>", re.DOTALL)
_RE_BUTTON = re.compile("<button[^>]*>", re.DOTALL)
_RE_I = re.compile("<i[^>]*>", re.DOTALL)
_RE_TABLE = re.compile("<table[^>]*>", re.DOTALL)
_RE_TD = re.compile("<td[^>]*>", re.DOTALL)
_RE_DIV = re.compile("<div[^>]*>", re.DOTALL)
_RE_DD = re.compile("<dd[^>]*>", re.DOTALL)
_RE_B = re.compile("<b[^>]*>", re.DOTALL)
_RE_FONT = re.compile("<font[^>]*>", re.DOTALL)
_RE_STRONG = re.compile("<strong[^>]*>", re.DOTALL)
_RE_SMALL = re.compile("<small[^>]*>", re.DOTALL)
_RE_SPAN = re.compile("<span[^>]*>", re.DOTALL)
_RE_A = re.compile("<a[^>]*>", re.DOTALL)
_RE_P = re.compile("<p[^>]*>", re.DOTALL)
_RE_UL = re.compile("<ul[^>]*>", re.DOTALL)
_RE_H1 = re.compile("<h1[^>]*>", re.DOTALL)
_RE_H2 = re.compile("<h2[^>]*>", re.DOTALL)
_RE_H3 = re.compile("<h3[^>]*>", re.DOTALL)
_RE_H4 = re.compile("<h4[^>]*>", re.DOTALL)
_RE_IMG = re.compile("<img[^>]*>", re.DOTALL)
_RE_OBJECT = re.compile("<object[^>]*>", re.DOTALL)
_RE_PARAM = re.compile("<param[^>]*>", re.DOTALL)
_RE_EMBED = re.compile("<embed[^>]*>", re.DOTALL)
_RE_TITLE = re.compile("<title[^>]*>", re.DOTALL)
_RE_LINK = re.compile("<link[^>]*>", re.DOTALL)
_RE_ENTITY = re.compile(r"&(#?)(\d{1,5}|\w{1,8})(;?)")
_RE_WHITESPACE = re.compile(r"\s+", re.DOTALL)
_RE_SPACE = re.compile(r"\s", re.DOTALL)
_RE_HYPHENS = re.compile(r"\-+", re.DOTALL)


# def get_header_from_response(url, header_to_get="", post=None, headers=None):
#     header_to_get = header_to_get.lower()
#     response = httptools.downloadpage(url, post=post, headers=headers, only_headers=True)
#     return response.headers.get(header_to_get)


# def read_body_and_headers(url, post=None, headers=None, follow_redirects=False, timeout=None):
#     response = httptools.downloadpage(url, post=post, headers=headers, follow_redirects=follow_redirects,
#                                       timeout=timeout)
#     return response.data, response.headers


def printMatches(matches):
    i = 0
    for match in matches:
        logger.debug("%d %s" % (i, match))
        i = i + 1


def find_single_match(data, patron, index=0):
    try:
        if index == 0:
            matches = re.search(patron, data, flags=re.DOTALL)
            if matches:
                if len(matches.groups()) == 1:
                    return matches.group(1)
                elif len(matches.groups()) > 1:
                    return matches.groups()
                else:
                    return matches.group()
            else:
                return ""
        else:
            matches = re.findall(patron, data, flags=re.DOTALL)
            return matches[index]
    except:
        return ""


# Parse string and extracts multiple matches using regular expressions
def find_multiple_matches(text, pattern):
    return re.findall(pattern, text, re.DOTALL)


def find_multiple_matches_groups(text, pattern, flags):
    r = re.compile(pattern, flags)
    return [m.groupdict() for m in r.finditer(text)]


# Convert html codes "&ntilde;" and replace it with "ñ" unicode utf-8 character
def decodeHtmlentities(data):
    global html5
    if html5 is None:
        from core.entities import html5

    def substitute_entity(match):
        ent = match.group(2) + match.group(3)
        res = ""
        while not ent in html5 and not ent.endswith(";") and match.group(1) != "#":
            # Exception for when '&' is used as an argument in the urls contained in the data
            try:
                res = ent[-1] + res
                ent = ent[:-1]
            except:
                break

        if match.group(1) == "#" and ent.replace(";", "").isdigit():
            return chr(int(ent.replace(";", "")))
        else:
            cp = html5.get(ent)
            if cp:
                return cp + res
            else:
                return match.group()

    return _RE_ENTITY.subn(substitute_entity, data)[0]


def unescape(text):
    """
    Removes HTML or XML character references and entities from a text string.
    keep &amp;, &gt;, &lt; in the source code.
    from Fredrik Lundh
    http://effbot.org/zone/re-sub.htm#unescape-html
    """

    if not ('&' in text and ';' in text):
        return text

    def fixup(m):
        text = m.group(0)
        ret = text
        if text[:2] == "&#":
            # character reference
            try:
                if text[:3] == "&#x":
                    return chr(int(text[3:-1], 16))
                else:
                    return chr(int(text[2:-1]))

            except ValueError:
                logger.error("error de valor")
                pass
        else:
            # named entity
            try:
                import html.entities as htmlentitydefs
                ret = chr(htmlentitydefs.name2codepoint[text[1:-1]])
            except KeyError:
                logger.error("keyerror")
                pass
            except:
                pass
        if type(ret) != str:
            ret = ret.decode()
        return ret  # leave as is

    return re.sub("&#?\w+;", fixup, str(text))


def htmlclean(cadena):
    cadena = _RE_HTML_COMMENT.sub("", cadena)

    cadena = cadena.replace("<center>", "")
    cadena = cadena.replace("</center>", "")
    cadena = cadena.replace("<cite>", "")
    cadena = cadena.replace("</cite>", "")
    cadena = cadena.replace("<em>", "")
    cadena = cadena.replace("</em>", "")
    cadena = cadena.replace("<u>", "")
    cadena = cadena.replace("</u>", "")
    cadena = cadena.replace("<li>", "")
    cadena = cadena.replace("</li>", "")
    cadena = cadena.replace("<turl>", "")
    cadena = cadena.replace("</tbody>", "")
    cadena = cadena.replace("<tr>", "")
    cadena = cadena.replace("</tr>", "")
    cadena = cadena.replace("<![CDATA[", "")
    cadena = cadena.replace("<wbr>", "")
    cadena = cadena.replace("<Br />", " ")
    cadena = cadena.replace("<BR />", " ")
    cadena = cadena.replace("<Br>", " ")
    cadena = _RE_BR.sub(" ", cadena)

    cadena = _RE_SCRIPT.sub("", cadena)

    cadena = _RE_OPTION.sub("", cadena)
    cadena = cadena.replace("</option>", "")

    cadena = _RE_BUTTON.sub("", cadena)
    cadena = cadena.replace("</button>", "")

    cadena = _RE_I.sub("", cadena)
    cadena = cadena.replace("</iframe>", "")
    cadena = cadena.replace("</i>", "")

    cadena = _RE_TABLE.sub("", cadena)
    cadena = cadena.replace("</table>", "")

    cadena = _RE_TD.sub("", cadena)
    cadena = cadena.replace("</td>", "")

    cadena = _RE_DIV.sub("", cadena)
    cadena = cadena.replace("</div>", "")

    cadena = _RE_DD.sub("", cadena)
    cadena = cadena.replace("</dd>", "")

    cadena = _RE_B.sub("", cadena)
    cadena = cadena.replace("</b>", "")

    cadena = _RE_FONT.sub("", cadena)
    cadena = cadena.replace("</font>", "")

    cadena = _RE_STRONG.sub("", cadena)
    cadena = cadena.replace("</strong>", "")

    cadena = _RE_SMALL.sub("", cadena)
    cadena = cadena.replace("</small>", "")

    cadena = _RE_SPAN.sub("", cadena)
    cadena = cadena.replace("</span>", "")

    cadena = _RE_A.sub("", cadena)
    cadena = cadena.replace("</a>", "")

    cadena = _RE_P.sub("", cadena)
    cadena = cadena.replace("</p>", "")

    cadena = _RE_UL.sub("", cadena)
    cadena = cadena.replace("</ul>", "")

    cadena = _RE_H1.sub("", cadena)
    cadena = cadena.replace("</h1>", "")

    cadena = _RE_H2.sub("", cadena)
    cadena = cadena.replace("</h2>", "")

    cadena = _RE_H3.sub("", cadena)
    cadena = cadena.replace("</h3>", "")

    cadena = _RE_H4.sub("", cadena)
    cadena = cadena.replace("</h4>", "")

    cadena = _RE_HTML_COMMENT2.sub("", cadena)

    cadena = _RE_IMG.sub("", cadena)

    cadena = _RE_OBJECT.sub("", cadena)
    cadena = cadena.replace("</object>", "")
    cadena = _RE_PARAM.sub("", cadena)
    cadena = cadena.replace("</param>", "")
    cadena = _RE_EMBED.sub("", cadena)
    cadena = cadena.replace("</embed>", "")

    cadena = _RE_TITLE.sub("", cadena)
    cadena = cadena.replace("</title>", "")

    cadena = _RE_LINK.sub("", cadena)

    cadena = cadena.replace("\t", "")
    # cadena = entityunescape(cadena)
    return cadena


def slugify(title):
    # print title

    # Substitutes accents and eñes
    title = title.replace("Á", "a")
    title = title.replace("É", "e")
    title = title.replace("Í", "i")
    title = title.replace("Ó", "o")
    title = title.replace("Ú", "u")
    title = title.replace("á", "a")
    title = title.replace("é", "e")
    title = title.replace("í", "i")
    title = title.replace("ó", "o")
    title = title.replace("ú", "u")
    title = title.replace("À", "a")
    title = title.replace("È", "e")
    title = title.replace("Ì", "i")
    title = title.replace("Ò", "o")
    title = title.replace("Ù", "u")
    title = title.replace("à", "a")
    title = title.replace("è", "e")
    title = title.replace("ì", "i")
    title = title.replace("ò", "o")
    title = title.replace("ù", "u")
    title = title.replace("ç", "c")
    title = title.replace("Ç", "C")
    title = title.replace("Ñ", "n")
    title = title.replace("ñ", "n")
    title = title.replace("/", "-")
    title = title.replace("&amp;", "&")

    # Lowercase
    title = title.lower().strip()

    # Remove invalid characters
    validchars = "abcdefghijklmnopqrstuvwxyz1234567890- "
    title = ''.join(c for c in title if c in validchars)

    # Replace duplicate blanks and line breaks
    title = _RE_WHITESPACE.sub(" ", title)

    # Replace blanks with hyphens
    title = _RE_SPACE.sub("-", title.strip())

    # Replace duplicate blanks and line breaks
    title = _RE_HYPHENS.sub("-", title)

    # Fix special cases
    if title.startswith("-"):
        title = title[1:]

    if title == "":
        title = "-" + str(time.time())

    return title


def remove_htmltags(string):
    return re.sub('<[^<]+?>', '', string)


def remove_show_from_title(title, show):
    # print slugify(title)+" == "+slugify(show)
    # Remove program name from title
    if slugify(title).startswith(slugify(show)):

        # Decode bytes to unicode when needed
        if isinstance(title, bytes):
            title = title.decode("utf-8", "replace")
        if isinstance(show, bytes):
            show = show.decode("utf-8", "replace")
        title = title[len(show):].strip()

        if title.startswith("-"):
            title = title[1:].strip()

        if title == "":
            title = str(time.time())

    return title


def get_filename_from_url(url):
    parsed_url = urlparse.urlparse(url)
    try:
        filename = parsed_url.path
    except:
        # If it fails it is because the implementation of parsed_url does not recognize the attributes as "path"
        if len(parsed_url) >= 4:
            filename = parsed_url[2]
        else:
            filename = ""

    if "/" in filename:
        filename = filename.split("/")[-1]

    return filename


def get_domain_from_url(url):
    parsed_url = urlparse.urlparse(url)
    try:
        filename = parsed_url.netloc
    except:
        # If it fails it is because the implementation of parsed_url does not recognize the attributes as "path"
        if len(parsed_url) >= 4:
            filename = parsed_url[1]
        else:
            filename = ""

    return filename


def get_season_and_episode(title):
    """
    Returns the season and episode number in "1x01" format obtained from the title of an episode
    Examples of different values ​​for title and its return value:
        "serie 101x1.strm", "s101e1.avi", "t101e1.avi"  -> '101x01'
        "Name TvShow 1x6.avi" -> '1x06'
        "Temp 3 episodio 2.avi" -> '3x02'
        "Alcantara season 13 episodie 12.avi" -> '13x12'
        "Temp1 capitulo 14" -> '1x14'
        "Temporada 1: El origen Episodio 9" -> '' (entre el numero de temporada y los episodios no puede haber otro texto)
        "Episodio 25: titulo episodio" -> '' (no existe el numero de temporada)
        "Serie X Temporada 1" -> '' (no existe el numero del episodio)
    @type title: str
    @param title: title of a series episode
    @rtype: str
    @return: Nseason and episode number in "1x01" format or empty string if not found
    """
    filename = ""
    patrons = ["(?:[^\w]|^)(\d+)\s*[x-]\s*(\d+)(?:[^\w]|$)", "(\d+)\s*×\s*(\d+)", "(?:s|t)(\d+)[ .]?(?:e|Ep\.?)(\d+)",
               "(?:(?:stag|season|stagione\w*)\s*(\d+))?\s*(?:ep|epi|epis|episod[ioe]?|puntata)[ .-]*(\d+)"]

    for patron in patrons:
        try:
            matches = re.compile(patron, re.I).search(title)
            if matches:
                season = matches.group(1)
                if not season:
                    season = 1
                filename = str(int(season)) + "x" + str(int(matches.group(2))).zfill(2)
                break
        except:
            pass

    logger.debug("'" + title + "' -> '" + filename + "'")

    return filename


def get_sha1(cadena):
    try:
        import hashlib
        devuelve = hashlib.sha1(cadena).hexdigest()
    except:
        import sha
        import binascii
        devuelve = binascii.hexlify(sha.new(cadena).digest())

    return devuelve


def get_md5(cadena):
    try:
        import hashlib
        devuelve = hashlib.md5(cadena).hexdigest()
    except:
        import md5
        import binascii
        devuelve = binascii.hexlify(md5.new(cadena).digest())

    return devuelve


def title_unify(title):
    import unicodedata

    u_title = ''
    if type(title) == str: title = u'' + title
    for c in unicodedata.normalize('NFD', title):
        cat = unicodedata.category(c)
        if cat != 'Mn':
            if cat == 'Pd':
                c_new = '-'
            elif cat in ['Ll', 'Lu', 'Nd'] or c == ':':
                c_new = c
            else:
                c_new = ' '
            u_title += c_new

    if (u_title.count(':') + u_title.count('-')) == 1:
        # subtitle, split but only if there's one, it might be part of title
        spl = u_title.replace(':', '-').split('-')
        u_title = spl[0] if len(spl[0]) > 5 else spl[1]

    return u_title.strip()


def girc(page_data, url, co, size='invisible'):
    """
    Code adapted from https://github.com/vb6rocod/utils/
    Copyright (C) 2019 vb6rocod
    and https://github.com/addon-lab/addon-lab_resolver_Project
    Copyright (C) 2021 ADDON-LAB, KAR10S
    """
    import re, random, string
    from core import httptools
    hdrs = {'Referer': url}
    rurl = 'https://www.google.com/recaptcha/api.js'
    aurl = 'https://www.google.com/recaptcha/api2'
    key = re.search(r"""(?:src="{0}\?.*?render|data-sitekey)=['"]?([^"']+)""".format(rurl), page_data)
    if key:
        key = key.group(1)
        # rurl = '{0}?render={1}'.format(rurl, key)
        page_data1 = httptools.downloadpage(rurl, headers=hdrs).data
        v = re.findall('releases/([^/]+)', page_data1)[0]
        rdata = {'ar': 1,
                 'k': key,
                 'co': co,
                 'hl': 'it',
                 'v': v,
                 'size': size,
                 'sa': 'submit',
                 'cb': ''.join([random.choice(string.ascii_lowercase + string.digits) for i in range(12)])}
        page_data2 = httptools.downloadpage('{0}/anchor?{1}'.format(aurl, httptools.urlparse.urlencode(rdata)), headers=hdrs).data
        rtoken = re.search('recaptcha-token.+?="([^"]+)', page_data2)
        if rtoken:
            rtoken = rtoken.group(1)
        else:
            return ''
        pdata = {'v': v,
                 'reason': 'q',
                 'k': key,
                 'c': rtoken,
                 'sa': '',
                 'co': co}
        hdrs.update({'Referer': aurl})
        page_data3 = httptools.downloadpage('{0}/reload?k={1}'.format(aurl, key), post=pdata, headers=hdrs).data
        gtoken = re.search('rresp","([^"]+)', page_data3)
        if gtoken:
            return gtoken.group(1)

    return ''
