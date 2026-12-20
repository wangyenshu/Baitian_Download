#!/usr/bin/env python3
"""
baitian_crawler.py - crawl the downloadable resources of 百田 (100bt.com) games.

What it crawls
  1. The old 百田下载中心 (www.100bt.com/download/...), which is now offline.
     Every page the Wayback Machine captured there is listed through its CDX
     API and read in raw form, then every resource link is pulled out:
     输入法皮肤 (.ssf / .qpys), QQ皮肤, 壁纸, 头像, 表情, 音乐, 课程表, 客户端.
     All three generations of the download center are covered:
       2013-14  /download/0_aola.html, aola_qq/0_list.html, aola_shurufa/0_list.html ...
       2015     /download/bz|qq|inp|em|ms|tx/aola/0xxx_list.html
       2016+    /download/download_aola.html + /download/js/data/aola.js
  2. News posts on the game's own site (aola.100bt.com/zixun/, still online)
     that carry files: 壁纸下载, 背包背景, 签名装饰, 表情, 课程表, 设计大赛人模 ...

Games: aola 奥拉星 (default), aobi 奥比岛, aoqi 奥奇传说, aoya 奥雅之光,
       lds 龙斗士, zj 奥奇战记, yg 阳光星球, baitian 百田 - or "all".

Output (in --out, default ./baitian_resources):
  manifest.csv  (UTF-8 with BOM, opens in Excel)   manifest.json
  files/<游戏>/<分类>/...   only with --download
  cache/                    raw pages, so a re-run doesn't fetch them again

Examples
  python baitian_crawler.py                      # 奥拉星: list everything
  python baitian_crawler.py --games all          # every 百田 game
  python baitian_crawler.py --check              # also test which files are still online
  python baitian_crawler.py --download --categories 输入法皮肤,QQ皮肤
  python baitian_crawler.py --all-news           # scan every news post, not just resource posts

Files are tried on 百田's own servers first (img2/img3.100bt.com still serve
most of them) and, failing that, from the Wayback Machine. Requests are
rate-limited; the archive is slow and sometimes answers 503, which is retried.
Standard library only, Python 3.8+.
"""

import argparse
import csv
import hashlib
import html as htmllib
import json
import os
import re
import socket
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import OrderedDict, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed

UA = "Mozilla/5.0 (compatible; baitian-resource-crawler/1.0; personal archiving)"
ARCHIVE = "https://web.archive.org"

GAMES = OrderedDict([
    ("aola", "奥拉星"), ("aobi", "奥比岛"), ("aoqi", "奥奇传说"), ("aoya", "奥雅之光"),
    ("lds", "龙斗士"), ("zj", "奥奇战记"), ("yg", "阳光星球"), ("baitian", "百田"),
])
GAME_ALIASES = {"bt": "baitian", "btqq": "baitian"}

# News list pages, {n} = page number from 0. Add more with --news-site game=URL.
NEWS_SITES = {"aola": "http://aola.100bt.com/zixun/{n}zixunlist.html"}
NEWS_KEYWORDS = r"壁纸|下载|头像|表情|课程表|输入法|[qQ]{2}皮肤|签名|背景|音乐|人模|屏保|桌面|课表"

RES_EXT = ("jpg", "jpeg", "png", "gif", "bmp", "webp", "ico", "rar", "zip", "7z",
           "ssf", "qpys", "bdi", "scel", "exe", "eif", "mp3", "wav", "wma", "mid",
           "swf", "xls", "xlsx", "doc", "docx", "pdf", "apk", "psd")
EXT_ALT = "|".join(RES_EXT)

# A quoted (or parenthesised) string that ends in a resource extension.
QUOTED_RX = re.compile(
    r"""(?P<pre>[=(:,\s]{0,3})["'(]\s*(?P<url>[^"'()\s<>]+?\.(?:%s))(?:\?[^"'\s<>]*)?\s*["')]""" % EXT_ALT,
    re.I)
# Unquoted wrapper links such as href=pWatch.html?src=... or DownloadFile?link=...
WRAP_RX = re.compile(r"(?:DownloadFile\?link=|pWatch\.html\?src=)(?P<url>[^\"'\s<>]+)", re.I)
UNWRAP_RX = re.compile(r"(?:DownloadFile\?link=|pWatch\.html\?src=)(.+)$", re.I)
# Page furniture, not resources.
SKIP_RX = re.compile(
    r"/_resource/|/resource/image/|/static/|/common/|/css/|/js/(?!data/)|/images/|"
    r"web-static\.archive\.org|favicon|logo|btn|banner|header_|footer_|/nav|icon",
    re.I)

CATEGORY_RULES = [
    ("输入法皮肤", r"/inp/|_shurufa|\.(?:ssf|qpys|bdi|scel)$|输入法"),
    ("QQ皮肤", r"/qq/|_qq/|[qQ]{2}皮肤"),
    ("表情", r"/em/|_biaoqing|/face/|\.eif$|表情"),
    ("音乐", r"/ms/|_yinyue|/music/|\.(?:mp3|wav|wma|mid)$|音乐|音效"),
    ("头像", r"/tx/|_touxiang|头像"),
    ("课程表", r"_kechengbiao|/class/|课程表|课表"),
    ("客户端", r"_kehuduan|\.(?:exe|apk)$|客户端"),
    ("签名", r"签名"),
    ("设计素材", r"人模|设计大赛"),
    ("宣传图", r"/xuanchuan/"),
    ("壁纸", r"/bz/|/wallpaper/|wp_list|/\d+_[a-z]+\.html|pWatch|壁纸|背景|大图"),
]
CATEGORY_RULES = [(name, re.compile(rx, re.I)) for name, rx in CATEGORY_RULES]

GAME_RULES = [re.compile(rx) for rx in (
    r"/download/(?:bz|qq|inp|em|ms|tx)/([a-z]+)/",
    r"/downloaddata/([a-z]+)/",
    r"/download/js/data/([a-z]+)\.js",
    r"/download/class/([a-z]+)\.swf",
    r"/download/download_([a-z]+)\.html",
    r"/download/(?:\d+_)?([a-z]+?)(?:_(?:biaoqing|yinyue|qq|shurufa|touxiang|kechengbiao|kehuduan))?(?:/|\.html)",
)]

GENERIC_LABEL = re.compile(r"^(?:下载|点击下载|立即下载|试听|点击|详情|\[详情\]|更多|>>|查看大图|点击查看原图)$")
CJK = re.compile(r"[\u4e00-\u9fff]")


def log(*args):
    msg = " ".join(str(a) for a in args)
    try:
        print(msg, file=sys.stderr, flush=True)
    except UnicodeEncodeError:
        print(msg.encode("ascii", "replace").decode(), file=sys.stderr, flush=True)


# --------------------------------------------------------------------------- HTTP

class Response(object):
    def __init__(self, status, url, headers, body, error=""):
        self.status, self.url, self.headers, self.body, self.error = status, url, headers, body, error

    @property
    def ctype(self):
        return (self.headers.get("Content-Type") or self.headers.get("content-type") or "").lower()


def quote_url(url):
    """Percent-encode non-ASCII characters (e.g. 奥拉星·炎王.ssf) but keep existing escapes."""
    return urllib.parse.quote(url, safe="%/:=&?~#+!$,;'@()*[]")


class Fetcher(object):
    """Rate-limited HTTP with retries. A host that fails `give_up` requests in a
    row (timeouts, refused connections, repeated 5xx) is skipped for the rest of
    the run, so one unresponsive site can't stall everything."""

    def __init__(self, cache_dir=None, delay_archive=3.0, delay_other=0.8,
                 retries_archive=6, retries_other=3, timeout_archive=60, timeout_other=20, give_up=3):
        self.cache_dir = cache_dir
        self.delay_archive, self.delay_other = delay_archive, delay_other
        self.retries_archive, self.retries_other = retries_archive, retries_other
        self.timeout_archive, self.timeout_other = timeout_archive, timeout_other
        self.give_up = give_up
        self._locks = defaultdict(threading.Lock)
        self._last = defaultdict(float)
        self._state = threading.Lock()
        self._fails = defaultdict(int)
        self.dead = set()
        self._dead_file = None
        if cache_dir:
            os.makedirs(cache_dir, exist_ok=True)
            # Remember unresponsive hosts for an hour, so a re-run doesn't wait on them again.
            self._dead_file = os.path.join(cache_dir, "dead_hosts.json")
            try:
                with open(self._dead_file, encoding="utf-8") as f:
                    saved = json.load(f)
                self.dead = {h for h, t in saved.items() if time.time() - t < 3600}
                if self.dead:
                    log("  (skipping hosts that didn't answer in the last hour: %s)" % ", ".join(sorted(self.dead)))
            except (OSError, ValueError):
                pass

    def is_dead(self, url_or_host):
        host = urllib.parse.urlsplit(url_or_host).hostname or url_or_host
        return host in self.dead

    def _note(self, host, ok):
        with self._state:
            if ok:
                self._fails[host] = 0
                return
            self._fails[host] += 1
            archive = host.endswith("archive.org")
            if self._fails[host] >= self.give_up * (3 if archive else 1) and host not in self.dead:
                self.dead.add(host)
                if self._dead_file and not archive:   # the archive's refusals are short-lived
                    try:
                        with open(self._dead_file, encoding="utf-8") as f:
                            saved = json.load(f)
                    except (OSError, ValueError):
                        saved = {}
                    saved[host] = time.time()
                    with open(self._dead_file, "w", encoding="utf-8") as f:
                        json.dump(saved, f)
                log("  !! %s stopped answering (%d failed requests in a row); skipping it for the rest "
                    "of this run. Pages fetched so far are cached - re-run later to continue." % (host, self._fails[host]))

    def _open(self, req, timeout):
        return urllib.request.urlopen(req, timeout=timeout)

    def _wait(self, host):
        delay = self.delay_archive if host.endswith("archive.org") else self.delay_other
        with self._locks[host]:
            wait = self._last[host] + delay - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            self._last[host] = time.monotonic()

    def request(self, url, method="GET", headers=None):
        host = urllib.parse.urlsplit(url).hostname or ""
        if host in self.dead:
            return Response(0, url, {}, b"", "skipped: %s not answering" % host)
        archive = host.endswith("archive.org")
        retries = self.retries_archive if archive else self.retries_other
        timeout = self.timeout_archive if archive else self.timeout_other
        hdrs = {"User-Agent": UA}
        hdrs.update(headers or {})
        last_err = ""
        for attempt in range(retries):
            self._wait(host)
            req = urllib.request.Request(quote_url(url), method=method, headers=hdrs)
            try:
                with self._open(req, timeout) as r:
                    body = b""
                    if method == "GET":
                        # A server can trickle a body for ages; cap the whole transfer.
                        deadline = time.monotonic() + timeout * 3
                        chunks = []
                        while True:
                            chunk = r.read(65536)
                            if not chunk:
                                break
                            chunks.append(chunk)
                            if time.monotonic() > deadline:
                                raise socket.timeout("transfer took longer than %ds" % (timeout * 3))
                        body = b"".join(chunks)
                    self._note(host, True)
                    return Response(r.status, r.geturl(), dict(r.headers), body)
            except urllib.error.HTTPError as e:
                if e.code in (429, 500, 502, 503, 504):
                    last_err = "HTTP %d" % e.code
                    wait = min(90, 5 * 2 ** attempt) if archive else min(30, 3 * 2 ** attempt)
                else:
                    try:
                        body = e.read()
                    except Exception:
                        body = b""
                    self._note(host, True)   # the server answered; it just doesn't have it
                    return Response(e.code, url, dict(e.headers or {}), body, "HTTP %d" % e.code)
            except Exception as e:  # URLError, timeouts, resets, IncompleteRead ...
                last_err = "%s: %s" % (type(e).__name__, e)
                wait = min(60, 3 * 2 ** attempt) if archive else min(20, 2 * 2 ** attempt)
            if attempt < retries - 1:
                log("    retry %d/%d in %ds - %s (%s)" % (attempt + 1, retries - 1, wait, url[:90], last_err[:60]))
                time.sleep(wait)
        self._note(host, False)
        return Response(0, url, {}, b"", last_err)

    def get_text(self, url):
        """GET a page (cached on disk). Returns (status, text)."""
        path = None
        if self.cache_dir:
            path = os.path.join(self.cache_dir, hashlib.sha1(url.encode("utf-8")).hexdigest() + ".bin")
            if os.path.exists(path):
                with open(path, "rb") as f:
                    return 200, decode(f.read(), "")
        r = self.request(url)
        if r.status == 200 and path:
            with open(path, "wb") as f:
                f.write(r.body)
        return r.status, decode(r.body, r.ctype)


def decode(body, ctype=""):
    m = re.search(r"charset=([\w-]+)", ctype or "")
    if not m:
        m = re.search(rb"<meta[^>]+charset=[\"']?([\w-]+)", body[:3000], re.I)
        enc = m.group(1).decode("ascii", "ignore") if m else ""
    else:
        enc = m.group(1)
    for e in [enc, "utf-8", "gb18030"]:
        if not e:
            continue
        try:
            return body.decode("gb18030" if e.lower() in ("gb2312", "gbk") else e)
        except (LookupError, UnicodeDecodeError):
            continue
    return body.decode("utf-8", "replace")


# --------------------------------------------------------------------------- parsing helpers

def norm_url(u):
    """Comparable form of a URL: no scheme, no :80, lower-case host."""
    s = urllib.parse.urlsplit(u.strip())
    host = (s.hostname or "").lower()
    path = s.path + ("?" + s.query if s.query else "")
    return host + path


def clean_original(u):
    return re.sub(r"^(https?://[^/:]+):80/", r"\1/", u)


def game_of(url):
    p = urllib.parse.urlsplit(url).path.lower()
    for rx in GAME_RULES:
        m = rx.search(p)
        if m:
            g = GAME_ALIASES.get(m.group(1), m.group(1))
            if g in GAMES:
                return g
    return None


def category_of(*texts):
    for t in texts:
        if not t:
            continue
        for name, rx in CATEGORY_RULES:
            if rx.search(t):
                return name
    return "其他"


def unwrap(u):
    m = UNWRAP_RX.search(u)
    if m:
        u = urllib.parse.unquote(m.group(1))
    return htmllib.unescape(u).strip()


def strip_tags(s):
    return re.sub(r"\s+", " ", htmllib.unescape(re.sub(r"<[^>]+>", " ", s))).strip()


def label_near(text, start, end):
    """Best-effort name for the resource whose link spans text[start:end]."""
    before = text[max(0, start - 700):start]
    after = text[end:end + 300]
    name = ""
    # JS data rows: ['47', '魔术之星完整版', '683k', './downloadData/...']
    m = re.search(r"\[\s*'[^']*'\s*,\s*'([^']+)'\s*,\s*'[^']*'\s*,\s*'?$", before)
    if m:
        name = m.group(1)
    # soundCtr.play('url','诱捕失败')
    if not name:
        m = re.match(r"""\s*["']?\s*,\s*["']([^"']{1,40})["']""", after)
        if m:
            name = m.group(1)
    item = re.split(r"</li>|<li[\s>]|</tr>", before)[-1]          # current list item
    block = re.split(r"</p>|</li>|</div>|<br\s*/?>|</tr>|</h\d>", before)[-1]  # current paragraph
    if not name:
        for rx in (r'class="songName"[^>]*>([^<]{1,40})<', r'\b(?:alt|title)="([^"]{1,40})"'):
            hits = [h.strip() for h in re.findall(rx, item) if h.strip()]
            hits = [h for h in hits if not GENERIC_LABEL.match(h) and "百田" not in h]
            if hits:
                name = hits[-1]
                break
    if not name:
        hits = [strip_tags(h) for h in re.findall(r">([^<>]{1,40})<", block[-250:])]
        hits = [h for h in hits if CJK.search(h) and not GENERIC_LABEL.match(h)
                and not re.search(r"点击|即可下载|尺寸", h)]
        if hits:
            name = hits[-1]
    # Anchor text right after the link, e.g. 1024*768
    variant = ""
    m = re.match(r'[^<>]*>\s*(?:<(?!/a)[^>]*>\s*)*([^<]{1,30}?)\s*</a>', after)
    if m:
        v = strip_tags(m.group(1))
        if v and not GENERIC_LABEL.match(v) and v != name:
            variant = v
    return " ".join(x for x in (name, variant) if x)


def extract_resources(text, base_url):
    """Return dicts {url, kind, label} for every resource referenced in text.
    A file referenced several times keeps the best kind (link > data > inline)
    and the first non-empty label."""
    found = OrderedDict()
    rank = {"link": 0, "data": 1, "inline": 2}
    path = urllib.parse.urlsplit(base_url).path
    if "/download/js/data/" in path:  # data files hold paths relative to /download/
        base_url = urllib.parse.urljoin(base_url, "/download/")
    hits = []
    for m in QUOTED_RX.finditer(text):
        hits.append((m.start("url"), m.end("url"), m.group("url")))
    for m in WRAP_RX.finditer(text):
        hits.append((m.start(), m.end("url"), m.group(0)))
    hits.sort()
    for start, end, raw in hits:
        u = unwrap(raw)
        if not re.search(r"\.(?:%s)$" % EXT_ALT, urllib.parse.urlsplit(u).path, re.I):
            continue
        u = urllib.parse.urljoin(base_url, u)
        if not u.startswith("http") or SKIP_RX.search(urllib.parse.urlsplit(u).path) \
                or "web.archive.org" in u:
            continue
        ctx = text[max(0, start - 40):start]
        if re.search(r"DownloadFile|pWatch|href\s*=\s*[\"']?[^\"'\s]*$", ctx + raw[:20], re.I):
            kind = "link"
        elif re.search(r"src\s*=\s*[\"']?$", ctx, re.I):
            kind = "inline"
        else:
            kind = "data"
        label = label_near(text, start, end)
        key = norm_url(u)
        old = found.get(key)
        if old is None:
            found[key] = {"url": u, "kind": kind, "label": label}
            continue
        if rank[kind] < rank[old["kind"]]:
            old["kind"] = kind
        if label and not old["label"]:
            old["label"] = label
    return list(found.values())


def page_title(text):
    m = re.search(r"<h1[^>]*>(.*?)</h1>", text, re.S | re.I) or \
        re.search(r"<title[^>]*>(.*?)</title>", text, re.S | re.I)
    return strip_tags(m.group(1))[:80] if m else ""


# --------------------------------------------------------------------------- source 1: archived download center

def cdx_rows(fetcher, prefix="100bt.com/download/"):
    """All 200-status captures under prefix: [(timestamp, original, mimetype, digest)]."""
    rows, resume = [], None
    while True:
        q = {"url": prefix, "matchType": "prefix", "output": "json",
             "fl": "timestamp,original,mimetype,digest", "filter": "statuscode:200",
             "collapse": "digest", "limit": "5000", "showResumeKey": "true"}
        if resume:
            q["resumeKey"] = resume
        status, text = fetcher.get_text(ARCHIVE + "/cdx/search/cdx?" + urllib.parse.urlencode(q))
        if status != 200:
            raise RuntimeError("Wayback CDX query failed (status %s). The archive may be down; try again later." % status)
        data = json.loads(text) if text.strip() else []
        resume = None
        for row in data[1:]:
            if len(row) == 1:          # resume key row
                resume = row[0]
            elif row:
                rows.append(tuple(row))
        if not resume:
            return rows


def pick_snapshots(snaps, n):
    snaps = sorted(snaps)
    if n <= 0 or len(snaps) <= n:
        return snaps
    idx = sorted({round(i * (len(snaps) - 1) / (n - 1)) for i in range(n)}) if n > 1 else [len(snaps) - 1]
    return [snaps[i] for i in idx]


def crawl_archive(fetcher, games, max_snapshots, add):
    """Returns the set of archived file URLs (norm_url form) under /download/."""
    log("[archive] listing captures of the old 百田下载中心 ...")
    rows = cdx_rows(fetcher)
    log("[archive] %d captures" % len(rows))
    pages = defaultdict(list)
    archived = set()
    for ts, original, mime, digest in rows:
        original = clean_original(original)
        if UNWRAP_RX.search(original):        # e.g. /download/pWatch.html?src=./downloadData/yg/...
            original = urllib.parse.urljoin(original, unwrap(original))
            mime = "resource"
        archived.add(norm_url(original).replace("www.", "", 1))
        g = game_of(original)
        is_page = mime.startswith("text/html") or "javascript" in mime or \
            re.search(r"\.(?:html?|js)$|/$", urllib.parse.urlsplit(original).path)
        if is_page:
            if g in games:
                pages[original].append(ts)
            continue
        path = urllib.parse.urlsplit(original).path
        if re.search(r"\.(?:%s)$" % EXT_ALT, path, re.I) and not SKIP_RX.search(path):
            if g in games or (g is None and "unknown" in games):
                add({"source": "archive-file", "game": g or "unknown", "url": original,
                     "page_url": "", "page_title": "", "snapshot": ts, "kind": "archived",
                     "label": "", "category": category_of(original)})
    total = sum(len(pick_snapshots(v, max_snapshots)) for v in pages.values())
    log("[archive] reading %d snapshots of %d pages" % (total, len(pages)))
    done = 0
    for original in sorted(pages):
        for ts in pick_snapshots(pages[original], max_snapshots):
            done += 1
            if fetcher.is_dead(ARCHIVE):
                log("[archive] the Wayback Machine isn't answering; stopping here. Re-run later to continue.")
                return archived
            status, text = fetcher.get_text("%s/web/%sid_/%s" % (ARCHIVE, ts, original))
            if status != 200:
                log("  ! %s %s -> %s" % (ts, original, status))
                continue
            title = page_title(text)
            n = 0
            for res in extract_resources(text, original):
                n += 1
                add({"source": "archive-page", "game": game_of(original), "url": res["url"],
                     "page_url": original, "page_title": title, "snapshot": ts,
                     "kind": res["kind"], "label": res["label"],
                     "category": category_of(res["url"], original, title)})
            log("  [%d/%d] %s %s: %d" % (done, total, ts, original, n))
    return archived


# --------------------------------------------------------------------------- source 2: news posts

def crawl_news(fetcher, game, template, all_news, add, posts=None):
    if posts:
        base = template.rsplit("/", 1)[0] + "/"
        picked = [(p if p.startswith("http") else base + p.strip() + ".html", "") for p in posts]
        log("[news] %s: %d given posts" % (GAMES.get(game, game), len(picked)))
        return scan_posts(fetcher, game, picked, add)
    log("[news] %s: %s" % (GAMES.get(game, game), template.format(n=0)))
    status, first = fetcher.get_text(template.format(n=0))
    if status != 200:
        log("  ! list page 0 -> %s, skipping" % status)
        return
    name = re.escape(template.split("{n}")[1])
    nums = [int(x) for x in re.findall(r"(\d+)" + name, first)]
    last = max(nums) if nums else 0
    articles = OrderedDict()
    art_rx = re.compile(r"""<a[^>]+href=["']([^"']*/(\d+)\.html)["'][^>]*>(.*?)</a>""", re.S | re.I)
    list_host = urllib.parse.urlsplit(template).hostname
    for n in range(0, last + 1):
        if fetcher.is_dead(list_host):
            log("  stopping the post list at page %d; using the %d posts found so far" % (n, len(articles)))
            break
        status, text = (200, first) if n == 0 else fetcher.get_text(template.format(n=n))
        if status != 200:
            log("  ! list page %d -> %s" % (n, status))
            continue
        for href, aid, inner in art_rx.findall(text):
            url = urllib.parse.urljoin(template.format(n=n), href)
            if urllib.parse.urlsplit(url).hostname != list_host:
                continue
            t = strip_tags(inner)
            if t and not GENERIC_LABEL.match(t):
                articles.setdefault(url, t)
        if n % 5 == 0 or n == last:
            log("  list page %d/%d, %d posts so far" % (n, last, len(articles)))
    picked = [(u, t) for u, t in articles.items() if all_news or re.search(NEWS_KEYWORDS, t)]
    log("[news] %d posts, %d to scan" % (len(articles), len(picked)))
    scan_posts(fetcher, game, picked, add)


def scan_posts(fetcher, game, picked, add):
    for i, (url, title) in enumerate(picked, 1):
        if fetcher.is_dead(url):
            log("  stopping; %d of %d resource posts not read yet - re-run later to finish" % (len(picked) - i + 1, len(picked)))
            break
        status, text = fetcher.get_text(url)
        if status != 200:
            log("  ! %s -> %s" % (url, status))
            continue
        title = title or page_title(text)
        m = re.search(r"时间[：:]\s*(\d{4}-\d{2}-\d{2}(?: \d{2}:\d{2})?)", text)
        date = m.group(1) if m else ""
        body = text
        m = re.search(r"""class=["']acontent["'\s]""", text)
        if m:
            end = text.find("artBtn", m.end())
            body = text[m.start():end if end > 0 else len(text)]
        n = 0
        for res in extract_resources(body, url):
            n += 1
            add({"source": "news", "game": game, "url": res["url"], "page_url": url,
                 "page_title": title, "snapshot": date, "kind": res["kind"],
                 "label": res["label"], "category": category_of(res["url"], title)})
        log("  [%d/%d] %s %s: %d" % (i, len(picked), date[:10], title[:30], n))


# --------------------------------------------------------------------------- check / download

def looks_like_file(r, url):
    if r.status != 200:
        return False
    final_path = urllib.parse.urlsplit(r.url).path
    if final_path in ("", "/") and urllib.parse.urlsplit(url).path not in ("", "/"):
        return False  # redirected to a home page
    if "text/html" in r.ctype and not re.search(r"\.html?$", url, re.I):
        return False
    return True


def check_live(fetcher, row):
    r = fetcher.request(row["url"], method="HEAD")
    if r.status in (403, 405, 501) or (r.status == 200 and not r.headers):
        r = fetcher.request(row["url"], headers={"Range": "bytes=0-0"})
        if r.status == 206:
            r.status = 200
    if looks_like_file(r, row["url"]):
        row["live_status"] = "online"
    elif r.status == 200:
        row["live_status"] = "gone (redirects to home page)"
    else:
        row["live_status"] = "gone (%s)" % (r.status or r.error)
    size = r.headers.get("Content-Length") or r.headers.get("content-length") or ""
    m = re.search(r"/(\d+)$", r.headers.get("Content-Range", ""))
    row["size"] = m.group(1) if m else size
    return row


def safe_name(name):
    name = re.sub(r'[\\/:*?"<>|\x00-\x1f]', "_", name).strip(" .")
    return name[:150] or "file"


def plan_path(out_dir, row, used):
    fname = safe_name(urllib.parse.unquote(os.path.basename(urllib.parse.urlsplit(row["url"]).path)))
    folder = os.path.join(out_dir, "files", GAMES.get(row["game"], row["game"] or "unknown"), row["category"])
    path = os.path.join(folder, fname)
    if path in used and used[path] != row["url"]:
        stem, ext = os.path.splitext(fname)
        path = os.path.join(folder, "%s_%s%s" % (stem, hashlib.sha1(row["url"].encode()).hexdigest()[:8], ext))
    used[path] = row["url"]
    return path


def mirrors(url):
    """百田's image servers mirror each other: img2/img3.100bt.com and img2/img3/img4.a0bi.com
    serve the same /upload/... paths, and one of them is often slow or down."""
    s = urllib.parse.urlsplit(url)
    # Files of the old download center (/download/em/1361266755892_.gif and the like) were
    # uploads of the old CMS and are still served from /upload/old/web/ on the image servers.
    name = os.path.basename(s.path)
    if (s.hostname or "").endswith("100bt.com") and s.path.startswith("/download/") \
            and re.match(r"^\d{10,}_?\.\w+$", name):
        return ["http://%s/upload/old/web/%s" % (h, name)
                for h in ("img2.a0bi.com", "img3.a0bi.com", "img3.100bt.com", "img2.100bt.com")]
    m = re.match(r"img(\d)\.(?:100bt|a0bi)\.com$", s.hostname or "")
    if not m:
        return []
    hosts = ["img%s.a0bi.com" % m.group(1), "img%s.100bt.com" % m.group(1),
             "img3.100bt.com", "img2.a0bi.com", "img3.a0bi.com", "img4.a0bi.com"]
    out = []
    for h in hosts:
        u = urllib.parse.urlunsplit((s.scheme, h, s.path, s.query, ""))
        if h != s.hostname and u not in out:
            out.append(u)
    return out


def download(fetcher, row, path, archived=None):
    """archived: archived file URLs under 100bt.com/download/ (from the CDX listing).
    Files there that the archive never captured are skipped instead of waited on."""
    if os.path.exists(path) and os.path.getsize(path) > 0:
        row["download"] = "already there"
        return row
    tries = [("live", row["url"])] + [("mirror", u) for u in mirrors(row["url"])]
    key = norm_url(row["url"]).replace("www.", "", 1)
    known_missing = archived is not None and key.startswith("100bt.com/download/") and key not in archived
    if not known_missing:
        ts = row["snapshot"] if re.match(r"^\d{14}$", row.get("snapshot", "")) else "2016"
        tries.append(("archive", "%s/web/%sid_/%s" % (ARCHIVE, ts, row["url"])))
    for how, url in tries:
        r = fetcher.request(url)
        if looks_like_file(r, row["url"]) and r.body:
            os.makedirs(os.path.dirname(path), exist_ok=True)
            tmp = path + ".part"
            with open(tmp, "wb") as f:
                f.write(r.body)
            os.replace(tmp, path)
            row["download"] = how
            row["size"] = str(len(r.body))
            return row
    row["download"] = "not found (never archived)" if known_missing else "not found"
    return row


# --------------------------------------------------------------------------- main

FIELDS = ["game_name", "category", "label", "url", "kind", "source", "page_title", "page_url",
          "snapshot", "live_status", "size", "download", "saved_as"]


def write_manifest(out_dir, rows):
    os.makedirs(out_dir, exist_ok=True)
    with open(os.path.join(out_dir, "manifest.json"), "w", encoding="utf-8") as f:
        json.dump(rows, f, ensure_ascii=False, indent=1)
    with open(os.path.join(out_dir, "manifest.csv"), "w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS, extrasaction="ignore")
        w.writeheader()
        for r in rows:
            w.writerow(r)


def run_pool(workers, fn, arglist, verb, every, out_dir, rows):
    """Run fn(*args) in threads. On Ctrl+C, save the manifest and exit at once
    (files are written as .part and renamed, so nothing half-written is kept)."""
    ex = ThreadPoolExecutor(workers)
    futs = [ex.submit(fn, *args) for args in arglist]
    try:
        for i, f in enumerate(as_completed(futs), 1):
            if i % every == 0 or i == len(futs):
                log("  %s %d/%d" % (verb, i, len(futs)))
    except KeyboardInterrupt:
        for f in futs:
            f.cancel()
        for r in rows:
            if r.get("saved_as") and not r.get("download"):
                r["saved_as"] = ""
        write_manifest(out_dir, rows)
        log("\nStopped. Progress saved; run the same command again to continue.")
        sys.stderr.flush()
        os._exit(130)
    ex.shutdown(wait=True)


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Crawl downloadable resources of 百田 games (输入法皮肤, QQ皮肤, 壁纸, 头像, 表情, 音乐, 课程表 ...).")
    p.add_argument("--games", default="aola", help="comma list of %s, or 'all' (default: aola)" % ",".join(GAMES))
    p.add_argument("--out", default="baitian_resources", help="output folder (default: ./baitian_resources)")
    p.add_argument("--no-archive", action="store_true", help="skip the archived download center")
    p.add_argument("--no-news", action="store_true", help="skip the news posts")
    p.add_argument("--all-news", action="store_true", help="scan every news post, not only ones whose title looks like a resource post")
    p.add_argument("--news-site", action="append", default=[], metavar="GAME=URL",
                   help="extra news list for a game, URL with {n} for the page number, e.g. aobi=http://aobi.100bt.com/zixun/{n}zixunlist.html")
    p.add_argument("--news-posts", default="",
                   help="scan only these news posts (ids or URLs, comma-separated) instead of crawling the whole post list")
    p.add_argument("--max-snapshots", type=int, default=3,
                   help="distinct archived versions to read per download-center page (default 3, 0 = all)")
    p.add_argument("--categories", default="", help="only check/download these categories, e.g. 输入法皮肤,QQ皮肤")
    p.add_argument("--check", action="store_true", help="test whether each file is still online at its original address")
    p.add_argument("--download", action="store_true", help="download the files (original server first, then the archive)")
    p.add_argument("--include-inline", action="store_true",
                   help="with --download, also fetch inline preview images (default: only real download links and data files)")
    p.add_argument("--workers", type=int, default=4, help="parallel checks/downloads (default 4)")
    p.add_argument("--delay-archive", type=float, default=3.0, help="seconds between archive requests (default 3; the archive refuses connections when asked too fast)")
    p.add_argument("--delay", type=float, default=0.8, help="seconds between requests to other hosts (default 0.8)")
    p.add_argument("--timeout", type=float, default=20,
                   help="seconds to wait for 百田's servers before retrying (default 20; the archive gets 60)")
    return p.parse_args(argv)


def main(argv=None, fetcher=None):
    a = parse_args(argv)
    if a.games.strip().lower() == "all":
        games = set(GAMES) | {"unknown"}
    else:
        games = {GAME_ALIASES.get(g.strip(), g.strip()) for g in a.games.split(",") if g.strip()}
        bad = games - set(GAMES)
        if bad:
            sys.exit("unknown game(s): %s (choose from %s)" % (", ".join(sorted(bad)), ", ".join(GAMES)))
    news_sites = dict(NEWS_SITES)
    for spec in a.news_site:
        g, _, url = spec.partition("=")
        if "{n}" not in url:
            sys.exit("--news-site needs {n} in the URL: %s" % spec)
        news_sites[g.strip()] = url.strip()
    fetcher = fetcher or Fetcher(os.path.join(a.out, "cache"), a.delay_archive, a.delay, timeout_other=a.timeout)

    rows, index = [], {}
    archived = None

    def add(row):
        key = norm_url(row["url"])
        if key in index:
            old = index[key]
            for k in ("label", "page_url", "page_title"):
                if row.get(k) and not old.get(k):
                    old[k] = row[k]
            if old.get("category") == "其他" and row.get("category") != "其他":
                old["category"] = row["category"]
            return
        row["game_name"] = GAMES.get(row["game"], row["game"])
        index[key] = row
        rows.append(row)

    try:
        if not a.no_archive:
            try:
                archived = crawl_archive(fetcher, games, a.max_snapshots, add)
            except RuntimeError as e:
                log("[archive] %s" % e)
            write_manifest(a.out, rows)
            log("[archive] %d resources so far, saved to %s" % (len(rows), os.path.join(a.out, "manifest.csv")))
        if not a.no_news:
            for g, tpl in news_sites.items():
                if g in games:
                    posts = [p.strip() for p in a.news_posts.split(",") if p.strip()]
                    crawl_news(fetcher, g, tpl, a.all_news, add, posts)
    except KeyboardInterrupt:
        write_manifest(a.out, rows)
        log("\nStopped. %d resources saved to %s. Pages already read are cached, so a re-run picks up quickly."
            % (len(rows), os.path.join(a.out, "manifest.csv")))
        sys.exit(130)
    write_manifest(a.out, rows)
    log("\n%d resources found -> %s" % (len(rows), os.path.join(a.out, "manifest.csv")))

    cats = {c.strip() for c in a.categories.split(",") if c.strip()}
    todo = [r for r in rows if not cats or r["category"] in cats]
    if a.check:
        log("[check] %d files" % len(todo))
        run_pool(a.workers, check_live, [(fetcher, r) for r in todo], "checked", 50, a.out, rows)
        write_manifest(a.out, rows)
    if a.download:
        todo = [r for r in todo if a.include_inline or r["kind"] != "inline"]
        used = {}
        jobs = []
        for r in todo:
            r["saved_as"] = os.path.relpath(plan_path(a.out, r, used), a.out)
            jobs.append(r)
        # Files still on 百田's image servers first; ones that need the (slow) archive last.
        jobs.sort(key=lambda r: 0 if mirrors(r["url"]) else 1)
        log("[download] %d files -> %s" % (len(jobs), os.path.join(a.out, "files")))
        run_pool(a.workers, download, [(fetcher, r, os.path.join(a.out, r["saved_as"]), archived) for r in jobs],
                 "downloaded", 25, a.out, rows)
        for r in jobs:
            if (r.get("download") or "").startswith("not found"):
                r["saved_as"] = ""
        write_manifest(a.out, rows)
        got = sum(1 for r in jobs if r.get("download") in ("live", "mirror", "archive", "already there"))
        log("[download] saved %d of %d" % (got, len(jobs)))

    summary = defaultdict(int)
    for r in rows:
        summary[(r["game_name"], r["category"])] += 1
    for (g, c), n in sorted(summary.items()):
        log("  %-6s %-6s %d" % (g, c, n))
    return rows


if __name__ == "__main__":
    main()
