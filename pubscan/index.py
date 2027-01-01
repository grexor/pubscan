"""pubScan WSGI backend: co-authorship networks from the graph files derived from OpenAlex.

pubScan <https://pubscan.org> - Copyright (C) 2025-2026 Gregor Rot
Free software under the GNU Affero General Public License, version 3 (LICENCE.md), with the additional
attribution terms of NOTICE.md: the pubScan notice with its link stays visible in the user interface.

Security notes
- every parameter travels in the query string; request bodies are never read (POST/PUT are rejected)
- actions are dispatched through an explicit table, never through attribute lookup
- all user input is validated/length-capped before it reaches the FTS5 MATCH expression of the name
  search (every token quoted, parameterized query) or the search log (no shell, control chars stripped)
- network builds are limited per client and server-wide so one visitor cannot occupy every worker thread
"""
import hashlib
import ipaddress
import json
import math
import os
import sys
import sqlite3
import datetime
import random
import re
import socket
import logging
import logging.handlers
import threading
import time
import urllib.parse
from itertools import combinations
from difflib import SequenceMatcher
from unidecode import unidecode
import numpy as np
try:
    from pubscan import graph as graph_module
    from pubscan import topics as topics_module
    from pubscan import pages as pages_module
    from pubscan import comments as comments_module
except ImportError: # running outside the package (tests): same folder
    import graph as graph_module
    import topics as topics_module
    import pages as pages_module
    import comments as comments_module
try:      # the share picture of an author (card.py) needs Pillow; without it the pages keep the picture of the site
    try:
        from pubscan import card as card_module
    except ImportError:
        import card as card_module
except ImportError:
    card_module = None
try:      # the steps of co-authorship between two researchers (degrees.py, action path); without it only that action is missing
    try:
        from pubscan import degrees as degrees_module
    except ImportError:
        import degrees as degrees_module
except Exception:
    degrees_module = None
try:      # the citations (citations.py); without them the pages show none
    try:
        from pubscan import citations as citations_module
    except ImportError:
        import citations as citations_module
except Exception:
    citations_module = None

# config
max_nodes = 100
max_edges = 1000

def paper_weight(n_authors):
    """Fractional co-authorship: a publication shared by n authors counts 1/(n-1) for each pair of them
    (a two-author paper counts 1, a 10-author paper 0.11, a 300-author consortium paper 0.003), so that
    real collaborators rank above co-signers of large consortium papers."""
    return 1.0 / max(n_authors - 1, 1)

def edge_width(weight):
    """Drawn edge width from the fractional weight: 1 px for consortium-only links, 7.5 px at most."""
    return round(min(7.5, 1.0 + 1.5 * weight), 1)

# request limits
MAX_PARAM_LENGTH = 5000          # longest accepted value of any query-string parameter
MAX_QUERY_FIELDS = 20            # parameters per request
MAX_AUTHOR_LENGTH = 200          # "author" parameter ("Name ORCID")
MAX_PUBS_PER_AUTHOR = 300        # publications kept per author (the newest); a node or edge never carries more than this
MAX_SUGGEST_LENGTH = 100         # "author_name" parameter
MAX_SUGGEST_TOKENS = 8           # name/ORCID tokens used in the FTS prefix query
MAX_TOPIC_AUTHORS = 100          # authors returned for one topic (topic_authors)
MAX_AUTHOR_TOPICS = 100          # terms returned for one author (author_topics)
MAX_TOPIC_SEARCH = 50            # terms returned for a text (topic_search: the list of the matching topics and keywords of the start page)
# Which pages search engines are asked to keep (action page). The others are sent as before, to everybody, but marked
# noindex; openalex/sitemap.py lists none of them. Among the authors those with a small network are marked: an author
# with fewer than MIN_INDEX_COAUTHORS co-authors in the data (about 37% of the 10.3 million authors; their pages brought
# 7% of the visitors from search engines in November and December 2026; see page()). From 16 December 2026 20:31 to
# 1 January 2027 only the authors without any co-author were marked (a single node: 359,462 authors), and on 16 December
# from 09:35 to 20:31 every author with fewer than 10 publications (4.7 million, most with a network).
MIN_INDEX_COAUTHORS = 10   # the page of an author is indexed from this number of co-authors on (the co-authors of the newest 200 publications, as top_coauthors counts them)
INDEXED_KINDS = {"topic", "subfield"}   # the list of a topic or a subfield is indexed, the list of a keyword is marked noindex
DONATE_PLACES = ("banner", "footer", "about", "end")   # where on the page a donation link was clicked (donate_click, place=; for the search log)
START_FROM = ("direct", "site", "author", "topic", "start", "back", "reload")   # where a view of the start page came from (start_view, from=; for the search log)
START_PARTS = ("topics", "about", "list", "comments")   # the part of the start page that was asked for (start_view, part=)
TOPIC_SOURCES = ("chip", "panel", "browse", "search")   # where on the page a topic list was opened from (topic_authors, from=; for the search log)
TOPIC_ORDERS = ("citations", "publications")   # the orders of a topic list (action topic_authors, sort=) next to the default, by adjusted citations
USE_EVENTS = ("node", "edge", "open", "double", "similar", "coauthor", "paper", "pub", "list", "share", "sort", "connect")   # what a visitor did on the page of a network (action use, what=; for the search log)
MAX_LIST_NODES = 200             # authors of the network on screen a publication list is compared with (get_author_publications, nodes=)
SIMILAR_TOPICS = 8               # similar researchers (similar_authors): the main topics of the author that are compared ...
SIMILAR_PER_TOPIC = 20000        # ... the authors read for each of them at most (those with about as many publications on it) ...
SIMILAR_FINALISTS = 60           # ... the best of them, whose whole topic profile is compared with the author's ...
SIMILAR_AUTHORS = 8              # ... and the number of researchers returned
MAX_CARD_FILES = 20000           # share pictures kept on disk (action card; about 100 kB each); the oldest go first
# The programs that fetch a page to show a preview of a link somebody shares (by their User-Agent). Only for them and
# for browsers a share picture is drawn; other crawlers follow og:image as well (150 pictures a minute within
# minutes of the first day) and get a picture that is already on disk, or else the picture of the site.
PREVIEWERS = re.compile(r"facebookexternalhit|Facebot|meta-externalagent|LinkedInBot|Twitterbot|Slackbot|Slack-ImgProxy|WhatsApp|TelegramBot|Discordbot|"
                        r"Bluesky|Mastodon|Pleroma|Akkoma|Misskey|SkypeUriPreview|MicrosoftPreview|Teams|Signal|Viber|Line/|redditbot|Pinterest|"
                        r"Embedly|Iframely|Synapse|Zulip|Mattermost|Google-InspectionTool|vkShare|Snap URL Preview|kakaotalk", re.I)
SITE_PICTURE = "https://raw.githubusercontent.com/grexor/pubscan/main/web/pubscan_splash.jpg"   # og:image of the pages without a picture of their own
CARD_DAYS = 30                   # a kept picture is drawn again after this many days
MAX_PAGE_COAUTHORS = max_nodes - 1   # co-authors listed in the page of an author as the server sends it: as many as the network shows
SUGGEST_NAMES = 6                # name matches in the search box suggestions (none when a topic matches)
MAX_SEARCH_RANKED = 3000         # name matches that author_search ranks by publications (of more, the first ones the index gives)
MAX_SEARCH_AUTHORS = 50          # authors returned by author_search (the list of all authors matching the search box)
SEARCH_TOPICS = 3                # main topics named for each of them
SUGGEST_TOPICS = 3               # matching topics / keywords in the search box suggestions
SUGGEST_TOPIC_AUTHORS = 5        # top authors shown under a topic in the suggestions when one topic matches ...
SUGGEST_TOPIC_AUTHORS_EACH = 3   # ... and under each of them when several match
MAX_CONCURRENT_NETWORKS = 12     # network builds running at the same time (server-wide; the daemon has 15 threads)
MAX_CONCURRENT_PER_IP = 4        # network builds running at the same time from one client address (a university or
                                 # company can share one address; most of the server-wide slots stay free for others)

ORCID_RE = re.compile(r"^\d{4}-\d{4}-\d{4}-\d{3}[\dX]$")
CONTROL_RE = re.compile(r"[\x00-\x1f\x7f]")

# Dockerfile env vars. pubscan_DB once named the SQLite file with authors and publications; today only its
# folder matters: it is where the data files are looked for
DB_names = os.environ.get("pubscan_DB_names")       # SQLite full-text index of the author names (openalex/db_names.py)
DATA_DIR = os.path.dirname(os.environ.get("pubscan_DB") or DB_names or "")
# memory-mapped graph and title file built by openalex/db_graph.py (default: <data folder>/graph): authors,
# publications, who wrote what, years, ids and titles. Without it no network can be built.
GRAPH_DIR = os.environ.get("pubscan_GRAPH") or (os.path.join(DATA_DIR, "graph") if DATA_DIR else None)
GRAPH = graph_module.load(GRAPH_DIR, os.environ.get("pubscan_EXCLUSIONS") or graph_module.EXCLUSIONS,
                          os.environ.get("pubscan_HIDDEN") or graph_module.HIDDEN)
# author-topic table built by openalex/db_topics.py on top of the graph (default: <data folder>/topics);
# without it the topic search actions answer with an error, everything else is unaffected
TOPICS_DIR = os.environ.get("pubscan_TOPICS") or (os.path.join(DATA_DIR, "topics") if DATA_DIR else None)
TOPICS = topics_module.load(TOPICS_DIR) if GRAPH is not None else None
# citations of the publications and of the authors on a topic (openalex/db_citations.py; default: <data folder>/citations):
# an addition, so files that are missing, or were built for other data, leave the rest as it is
CITATIONS_DIR = os.environ.get("pubscan_CITATIONS") or (os.path.join(DATA_DIR, "citations") if DATA_DIR else None)
try:
    CITATIONS = citations_module.load(CITATIONS_DIR, GRAPH, TOPICS) if citations_module is not None else None
except Exception as error:
    CITATIONS = None
    print(f"pubscan: no citations: {error}", file=sys.stderr)

def publication_records(pubs):
    """The publications as the page lists them (Graph.records), each with "cited", its number of citations in OpenAlex."""
    records = GRAPH.records(pubs)
    if CITATIONS is not None:
        for p, record in zip(pubs, records):
            record["cited"] = CITATIONS.of_publication(p)
    return records

def sample_edges(edges, count, center_id):
    """Random sample of edges that is the same whenever the same network is requested: the generator is seeded
    with the ORCID of the central author. (A generator seeded once per process would hand every request different
    edges, and with them different clusters, colours and positions in the browser at every reload.)"""
    return random.Random(center_id).sample(edges, count)

def year_span(years):
    """[first, last] of the given publication years (unknown years are skipped), or None when no year is known."""
    known = [year for year in years if isinstance(year, int) and year > 0]
    return [min(known), max(known)] if known else None

def open_db(path):
    c = sqlite3.connect(f"file:{path}?immutable=1", uri=True)
    c.execute("PRAGMA query_only = ON;")
    c.execute("PRAGMA cache_size = 10000;")   # ~10 MB
    c.execute("PRAGMA mmap_size = 268435456;")       # 256 MB memory-mapped I/O
    c.execute("PRAGMA temp_store = MEMORY;")
    c.execute("PRAGMA synchronous = OFF;")
    c.execute("PRAGMA journal_mode = OFF;")
    return c

# one connection per worker thread: a single sqlite3 connection shared by all mod_wsgi threads can
# mix up statements that run at the same time; the file is opened read-only, so per-thread connections are cheap
_thread_db = threading.local()

def get_conn_names():
    c = getattr(_thread_db, "conn_names", None)
    if c is None:
        c = _thread_db.conn_names = open_db(DB_names)
    return c

pubscan_folder = os.path.dirname(os.path.realpath(__file__))

# search log: plain file appends through the logging module (no shell), rotated at 20 MB so that
# request floods cannot fill the disk
log_filename = os.environ.get("pubscan_log_filename") or os.path.join(pubscan_folder, "pubscan.log")
search_log = logging.getLogger("pubscan.search")
search_log.setLevel(logging.INFO)
search_log.propagate = False
if not search_log.handlers:
    try:
        _handler = logging.handlers.RotatingFileHandler(log_filename, maxBytes=20 * 1024 * 1024, backupCount=20, encoding="utf-8")
    except OSError:
        _handler = logging.StreamHandler(sys.stderr)
    _handler.setFormatter(logging.Formatter("%(message)s"))
    search_log.addHandler(_handler)

# page log: one line per request for a page (action page), with the request headers that tell a browser from a program
# that only calls itself one (pages.log next to the search log; a browser sends Sec-Fetch-*, Accept-Language and, if it
# is Chrome, sec-ch-ua with every page it opens). Tab separated: time, address, method, path, Sec-Fetch-Mode, -Site,
# -Dest, -User, sec-ch-ua, Accept-Language, Accept, Accept-Encoding, Upgrade-Insecure-Requests, referrer, User-Agent,
# the names of all request headers, and the verdict: "ok" or why the request was refused (see posing()). Rotated at
# 200 MB, about a day is kept. db/staging/crawler_daily.py reads it for the daily report.
pages_log = logging.getLogger("pubscan.pages")
pages_log.setLevel(logging.INFO)
pages_log.propagate = False
if not pages_log.handlers:
    try:
        _handler = logging.handlers.RotatingFileHandler(os.path.join(os.path.dirname(log_filename), "pages.log"), maxBytes=200 * 1024 * 1024, backupCount=4, encoding="utf-8")
    except OSError:
        _handler = logging.NullHandler()
    _handler.setFormatter(logging.Formatter("%(message)s"))
    pages_log.addHandler(_handler)

# Programs that pose as browsers. They fetch pages only (never a script or a data call), from thousands of addresses,
# and were three quarters of all requests in December 2026; a crawler that names itself is not touched. A page request
# is refused when the User-Agent says Chrome or Firefox and the request is not what that browser sends (posing()).
REFUSE_POSING = True
KNOWN_FOR = 1800                 # seconds an address stays known after its last request (rule "unknown-referrer")
REFUSED_PAGE = ("<!DOCTYPE html><html lang=\"en\"><head><meta charset=\"utf-8\"><meta name=\"robots\" content=\"noindex\"><title>pubScan</title></head>"
                "<body style=\"font-family: sans-serif; margin: 3em\"><p>pubScan could not tell this request from an automated one.</p>"
                "<p><a href=\"\" rel=\"noreferrer\" onclick=\"document.cookie = 'seen=1; path=/; max-age=31536000; SameSite=Lax';\">Load the page again</a>, or write to the address on <a href=\"https://pubscan.org/\">pubscan.org</a> if this keeps happening.</p></body></html>")


class RecentAddresses:
    """Addresses that were served within the last KNOWN_FOR seconds: a page that was not refused, or a script or data
    call (in memory, forgotten at a restart). A refused request does not make an address known: until 18 December
    2026 it did, and a program refused by any rule passed "unknown-referrer" with its next request."""
    def __init__(self):
        self.last, self.lock = {}, threading.Lock()
        self.refused = {}        # address: time it was refused by the rule "unknown-referrer" and has not shown a browser since

    def touch(self, ip):
        """Note a served request of the address."""
        now = time.monotonic()
        self.last[ip] = now
        if len(self.last) > 300000 and self.lock.acquire(blocking=False):
            try:
                self.last = {a: t for a, t in list(self.last.items()) if now - t < KNOWN_FOR}
                self.refused = {a: t for a, t in list(self.refused.items()) if now - t < KNOWN_FOR}
            finally:
                self.lock.release()

    def is_known(self, ip):
        t = self.last.get(ip)
        return t is not None and time.monotonic() - t < KNOWN_FOR

    def refuse(self, ip):
        self.refused[ip] = time.monotonic()

    def admit(self, ip):
        if self.refused:
            self.refused.pop(ip, None)

    def is_refused(self, ip):
        t = self.refused.get(ip)
        return t is not None and time.monotonic() - t < KNOWN_FOR


recent_addresses = RecentAddresses()

# Requests that say they are Google's crawler and are not: "Google-InspectionTool" from home connections
# (1,496 page requests from 294 addresses in the night to 18 December 2026; no named crawler is judged otherwise).
# In three weeks of the search log all 1.43 million requests of Googlebot and GoogleOther came from the ranges of
# google_ranges.txt, and 308 requests with a Google agent did not. An address outside the ranges is asked for its
# name (as Google advises: the name ends with googlebot.com, google.com or googleusercontent.com and leads back to
# the address), so a range Google adds later is not refused. The name service takes up to 20 seconds for some of the
# addresses: it is asked on the side, the request waits GOOGLE_WAIT seconds for it and is refused with 429 (come
# back later, which Google does) when there is no answer yet.
GOOGLE_AGENT = re.compile(r"Googlebot|GoogleOther|Google-InspectionTool", re.I)
GOOGLE_WAIT = 1.0
GOOGLE_RANGES = []
try:
    with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "google_ranges.txt")) as f:
        GOOGLE_RANGES = [ipaddress.ip_network(line.strip()) for line in f if line.strip() and not line.startswith("#")]
except Exception:
    GOOGLE_RANGES = []           # no list: nothing is refused
google_names = {}                # address outside the ranges: (True if its name is Google's, time until which this holds)
google_asking = {}               # address: thread that is asking for its name


def google_name(ip):
    """Ask the name service whether the address is Google's and note the answer (runs in its own thread)."""
    try:
        try:
            name = socket.gethostbyaddr(ip)[0].lower().rstrip(".")
            found = name.endswith((".googlebot.com", ".google.com", ".googleusercontent.com")) and ip in socket.gethostbyname_ex(name)[2]
            keep = 86400
        except (socket.herror, socket.gaierror) as error:
            # no name for the address (herror 1, EAI_NONAME): decided. Anything else: the service failed, ask again later
            found, keep = False, 86400 if error.args and error.args[0] in (1, socket.EAI_NONAME) else 600
        except Exception:
            found, keep = False, 600
        if len(google_names) > 20000:
            google_names.clear()
        google_names[ip] = (found, time.monotonic() + keep)
    finally:
        google_asking.pop(ip, None)


def from_google(ip):
    """True if the address is one of Google's: in GOOGLE_RANGES, or with a name of Google (see above)."""
    if not GOOGLE_RANGES:
        return True
    try:
        address = ipaddress.ip_address(ip)
    except ValueError:
        return True
    if any(address.version == net.version and address in net for net in GOOGLE_RANGES):
        return True
    noted = google_names.get(ip)
    if noted and time.monotonic() < noted[1]:
        return noted[0]
    thread = google_asking.get(ip)
    if thread is None:
        if len(google_asking) >= 50:
            return False
        thread = google_asking[ip] = threading.Thread(target=google_name, args=(ip,), daemon=True)
        thread.start()
    thread.join(GOOGLE_WAIT)
    noted = google_names.get(ip)
    return bool(noted and noted[0])

# A program that runs a real browser (Chrome on Linux, complete headers, the scripts of the page are run) cannot be told
# from a person by one request. It can by where it comes from: every request from another address of the same few
# networks, each address once, none with a cookie (rule "crowded-network", 17 December 2026: 14,000 such requests in
# 14 hours from 856 networks; a person on Linux was one request in several hundred).
OLD_CHROME = 150                     # rule "old-browser": a desktop Chrome below this version (the current one was 159 on
                                     # 17 December 2026; 4% of the Chrome visitors from Google were below 150, 98% of the programs)
CROWD_AGENT = "X11; Linux x86_64"    # the desktop this is counted for
CROWD_LIMIT = 4                      # addresses of one network (a.b.*.*) that came without a cookie ...
CROWD_FOR = 6 * 3600                 # ... within this many seconds: from the next one on they are refused


class NewcomerNetworks:
    """Per network (the first two numbers of an IPv4 address, the first two groups of an IPv6 one): the addresses
    that asked for a page without a cookie and when (in memory, forgotten at a restart)."""
    def __init__(self):
        self.nets, self.lock = {}, threading.Lock()

    def crowded(self, ip):
        """Note the address; True if its network has had CROWD_LIMIT or more such addresses within CROWD_FOR."""
        now = time.monotonic()
        net = ":".join(ip.split(":")[:2]) if ":" in ip else ".".join(ip.split(".")[:2])
        with self.lock:
            seen = self.nets.setdefault(net, {})
            seen[ip] = now
            if len(seen) > 2 * CROWD_LIMIT:              # forget the old ones (a crowded network keeps its newest)
                for a in [a for a, t in seen.items() if now - t >= CROWD_FOR]:
                    del seen[a]
                if len(seen) > 50:
                    for a in sorted(seen, key=seen.get)[:-50]:
                        del seen[a]
            if len(self.nets) > 100000:
                self.nets = {k: v for k, v in self.nets.items() if any(now - t < CROWD_FOR for t in v.values())}
            return sum(1 for t in seen.values() if now - t < CROWD_FOR) >= CROWD_LIMIT


newcomer_networks = NewcomerNetworks()

# A program that reads the site page after page from one address, as a browser with complete headers (22 December 2026:
# 77,000 author pages in 13 hours from one address as Chrome 152 on Windows, "coming from Google"; two more like it).
# Counted is not the address, which a university or an office may share, but one browser at that address: the address
# with the User-Agent and the language (each of the three used one such combination throughout). The busiest combination
# that was not one of them had 37 pages in an hour.
BUSY_LIMIT = 300                 # pages without a cookie that one browser at one address gets ...
BUSY_FOR = 3600                  # ... within this many seconds (rule "too-many-pages")
BUSY_AGENT = re.compile(r"(Chrome|CriOS|Firefox|FxiOS|Version)/\d")   # a browser; a program that names itself is not counted


class BusyBrowsers:
    """Pages asked for without a cookie, per address, User-Agent and language (in memory, forgotten at a restart).
    Counted in windows of BUSY_FOR seconds; the last window counts with the part of it that is still within
    BUSY_FOR. Refused requests count too, so a program stays refused until it slows down."""
    def __init__(self):
        self.seen, self.lock = {}, threading.Lock()      # key: [number of the window, pages in it, pages in the window before]

    def busy(self, ip, agent, language, now=None):
        """Note a page request; True if this browser is over the limit."""
        now = time.monotonic() if now is None else now
        window, part = int(now // BUSY_FOR), (now % BUSY_FOR) / BUSY_FOR
        key = hash((ip, agent, language))
        with self.lock:
            entry = self.seen.get(key)
            if entry is None:
                if len(self.seen) > 200000:
                    self.seen = {k: v for k, v in self.seen.items() if v[0] >= window - 1}
                entry = self.seen[key] = [window, 0, 0]
            elif entry[0] != window:
                entry[:] = [window, 0, entry[1] if entry[0] == window - 1 else 0]
            entry[1] += 1
            return entry[1] + entry[2] * (1 - part) > BUSY_LIMIT


busy_browsers = BusyBrowsers()

class BadRequest(Exception):
    pass

class NotFound(Exception):
    pass

class Busy(Exception):
    pass

class Redirect(Exception):
    pass

class ConcurrencyLimiter:
    """Counts network builds in flight, server-wide and per client address (the WSGI daemon runs
    as one process, so in-memory counters cover every worker thread)."""

    def __init__(self, max_total, max_per_ip):
        self.max_total = max_total
        self.max_per_ip = max_per_ip
        self.lock = threading.Lock()
        self.total = 0
        self.per_ip = {}

    def acquire(self, ip):
        with self.lock:
            if self.total >= self.max_total or self.per_ip.get(ip, 0) >= self.max_per_ip:
                return False
            self.total += 1
            self.per_ip[ip] = self.per_ip.get(ip, 0) + 1
            return True

    def release(self, ip):
        with self.lock:
            self.total = max(0, self.total - 1)
            left = self.per_ip.get(ip, 0) - 1
            if left <= 0:
                self.per_ip.pop(ip, None)
            else:
                self.per_ip[ip] = left

network_limiter = ConcurrencyLimiter(MAX_CONCURRENT_NETWORKS, MAX_CONCURRENT_PER_IP)
# the header that tells a browser to use https for this site from now on (see TableClass.start)
HSTS = ("Strict-Transport-Security", "max-age=31536000")
# programs that fetch a page to show a preview of a shared link: for them the head of a shared Connect result
# names the number of steps even when nobody has searched the pair since the restart (action connect_page)
PREVIEW_FETCHER = re.compile(r"LinkedInBot|facebookexternalhit|Facebot|Twitterbot|Slackbot|WhatsApp|TelegramBot|Discordbot|Mastodon|Bluesky|redditbot|Embedly|Iframely|SkypeUriPreview", re.I)
STEPS_KEPT = 86400             # seconds a noted number of steps is used for the head of the Connect page
connect_steps = {}             # (smaller author id, larger author id): (steps or None, time of the search)


def note_steps(a, b, steps):
    """Note the number of co-authorship steps a search found between two authors (None: no chain)."""
    if len(connect_steps) > 20000:
        connect_steps.clear()
    connect_steps[(min(a, b), max(a, b))] = (steps, time.monotonic())


def known_steps(a, b):
    """(True, steps or None) when a search of the last day found the steps between the two authors, else (False, None)."""
    noted = connect_steps.get((min(a, b), max(a, b)))
    if noted is None or time.monotonic() - noted[1] > STEPS_KEPT:
        return False, None
    return True, noted[0]


path_limiter = ConcurrencyLimiter(3, 2)      # searches for the path between two researchers (action path): each may take 200 MB for a moment

class Likes():
    """The likes of the site (the heart in the page header): one per browser. The page gives every browser a
    random id of its own (kept in the browser's storage) and sends it with a like. The likes are kept in a small
    text file next to the data, one line per like with the time and a salted hash of that id (no client address
    is stored); the first line holds the salt, and a like taken back is a line with "-" before the hash. The file is read once, the count lives in memory
    (the WSGI daemon runs as one process), and every new like is one appended line."""

    def __init__(self, path):
        self.path = path
        self.lock = threading.Lock()
        self.keys = set()
        self.salt = ""
        try:
            with open(path, encoding="utf-8") as f:
                for line in f:
                    fields = line.split()
                    if len(fields) == 3 and fields[0] == "#" and fields[1] == "salt":
                        self.salt = fields[2]
                    elif len(fields) >= 2 and not line.startswith("#"):
                        if fields[-1].startswith("-"):
                            self.keys.discard(fields[-1][1:])
                        else:
                            self.keys.add(fields[-1])
        except (OSError, TypeError): # no file yet, or no data folder
            pass

    def append(self, line):
        fd = os.open(self.path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
        try:
            os.write(fd, line.encode("utf-8"))
        finally:
            os.close(fd)

    def key(self, who):
        return hashlib.sha256((self.salt + " " + who).encode("utf-8")).hexdigest()[:24]

    def state(self, who):
        with self.lock:
            return {"likes": len(self.keys), "liked": bool(who) and bool(self.salt) and self.key(who) in self.keys}

    def add(self, who):
        """Counts the like of this browser, once. Raises OSError when the file cannot be written."""
        with self.lock:
            if not self.salt:
                salt = os.urandom(16).hex()
                self.append(f"# salt {salt}\n")
                self.salt = salt
            key = self.key(who)
            if key not in self.keys:
                self.append(f"{datetime.datetime.now():%Y-%m-%d %H:%M:%S}\t{key}\n")
                self.keys.add(key)
            return {"likes": len(self.keys), "liked": True}

    def remove(self, who):
        """Takes the like of this browser back, if there is one."""
        with self.lock:
            key = self.key(who) if self.salt else ""
            if key in self.keys:
                self.append(f"{datetime.datetime.now():%Y-%m-%d %H:%M:%S}\t-{key}\n")
                self.keys.discard(key)
            return {"likes": len(self.keys), "liked": False}

class Cards():
    """The share pictures of authors on disk (action card): <folder>/<ORCID>.png. A picture is drawn once and kept;
    it is drawn again when the data, the drawing code or a file of corrections is newer than it, or after CARD_DAYS
    days. At most MAX_CARD_FILES are kept: when there are more, the oldest tenth is removed."""

    def __init__(self, folder, newer_than=()):
        self.folder = folder
        self.newer_than = [path for path in newer_than if path]
        self.lock = threading.Lock()
        self.written = 0

    def path(self, orcid):
        return os.path.join(self.folder, orcid + ".png")

    def valid_from(self):
        """A picture older than this is out of date: the newest change of the data and of the code that draws."""
        times = [time.time() - CARD_DAYS * 86400]
        for path in self.newer_than:
            try:
                times.append(os.path.getmtime(path))
            except OSError:
                pass
        return max(times)

    def get(self, orcid):
        if not self.folder:
            return None
        path = self.path(orcid)
        try:
            if os.path.getmtime(path) < self.valid_from():
                return None
            with open(path, "rb") as f:
                return f.read()
        except OSError:
            return None

    def put(self, orcid, data):
        if not self.folder:
            return
        try:
            os.makedirs(self.folder, exist_ok=True)
            temporary = self.path(orcid) + f".{threading.get_ident()}.tmp"
            with open(temporary, "wb") as f:
                f.write(data)
            os.replace(temporary, self.path(orcid))
            with self.lock:
                self.written += 1
                prune = self.written % 200 == 1
            if prune:
                self.prune()
        except OSError:
            pass

    def prune(self):
        files = []
        with os.scandir(self.folder) as entries:
            for entry in entries:
                if entry.name.endswith(".png"):
                    files.append((entry.stat().st_mtime, entry.path))
        if len(files) > MAX_CARD_FILES:
            files.sort()
            for _, path in files[:len(files) - MAX_CARD_FILES + MAX_CARD_FILES // 10]:
                try:
                    os.remove(path)
                except OSError:
                    pass

cards = Cards(os.environ.get("pubscan_cards") or (os.path.join(DATA_DIR, "cards") if DATA_DIR else None),
              [os.path.join(GRAPH_DIR, "orcids.npy") if GRAPH_DIR else None, getattr(card_module, "__file__", None),
               graph_module.EXCLUSIONS, graph_module.HIDDEN, graph_module.NAMES])

likes = Likes(os.environ.get("pubscan_likes") or (os.path.join(DATA_DIR, "likes.tab") if DATA_DIR else None))

# the comments of visitors at the bottom of the start page (comments.py): kept next to the data like the likes
comments = comments_module.Comments(os.environ.get("pubscan_comments") or (os.path.join(DATA_DIR, "comments.tab") if DATA_DIR else None))

def client_ip(environ):
    """Client address for logs and limits. The host reverse proxy appends the real address as the
    last X-Forwarded-For entry (anything before it was sent by the client and is not trusted)."""
    forwarded = environ.get("HTTP_X_FORWARDED_FOR", "")
    ip = forwarded.rsplit(",", 1)[-1] if forwarded else environ.get("REMOTE_ADDR", "")
    ip = re.sub(r"[^0-9a-fA-F.:]", "", ip.strip())[:45]
    return ip or "unknown"

CRAWLER = re.compile(r"[A-Za-z0-9_.-]*(?:bot|crawl|spider|slurp|archiver|fetch|scrape|preview|monitor|headless)[A-Za-z0-9_.-]*"
                     r"|GoogleOther|Google-InspectionTool|Google-Extended|facebookexternalhit|ChatGPT-User|Claude-User"
                     r"|curl|Wget|python-requests|python-urllib|aiohttp|httpx|Go-http-client|okhttp|libwww-perl|Scrapy|Java/",
                     re.IGNORECASE)


def crawler_name(user_agent):
    """Name of the crawler or script a User-Agent states ("GPTBot", "curl"), "unnamed" for a missing User-Agent,
    "" for a browser. Only what the client says about itself: a crawler that poses as a browser is not recognised."""
    if not user_agent or not user_agent.strip():
        return "unnamed"
    found = CRAWLER.search(user_agent)
    return found.group(0).strip(".-/")[:30] if found else ""


def clean_for_log(text, limit=300):
    return CONTROL_RE.sub(" ", str(text))[:limit]

def sanitize_value(value: str) -> str:
    value = value.strip()
    return re.sub(r'[^\w\s,-]', '', value)

def build_match_query(author_name: str):
    """FTS5 MATCH expression for the autocomplete: every token is a quoted string, so no FTS
    operator, column filter or NEAR syntax can be injected. Tokens of 2+ characters are prefix
    terms (covered by the prefix index), single characters (initials) are exact terms, which keeps
    the query cheap. Returns the expression and the tokens used."""
    tokens = re.findall(r"[a-z0-9]+", unidecode(author_name).lower())[:MAX_SUGGEST_TOKENS]
    query = " ".join(f'"{token}"*' if len(token) > 1 else f'"{token}"' for token in tokens)
    return query, tokens

def name_sort(name, search):
    """Rank a suggestion ("Name ORCID") against the lowercase typed text: exact name first, then names
    starting with the text, then by similarity."""
    person = name.rsplit(" ", 1)[0].lower()
    if person == search:
        return (0, 0)
    elif person.startswith(search):
        return (1, 0)
    else:
        similarity = SequenceMatcher(None, search, person).ratio()
        return (2, -similarity)

class TableClass():

    # action -> (method, JSON response); the only attributes a request can reach
    ACTIONS = {
        "version": ("version", False),
        "get_update_date": ("get_update_date", False),
        "get_author_network": ("get_author_network", True),
        "get_author_publications": ("get_author_publications", True),
        "author_suggest": ("author_suggest", True),
        "suggest": ("suggest", True),
        "author_search": ("author_search", True),
        "topic_suggest": ("topic_suggest", True),
        "topic_authors": ("topic_authors", True),
        "topic_index": ("topic_index", True),
        "topic_search": ("topic_search", True),
        "author_topics": ("author_topics", True),
        "similar_authors": ("similar_authors", True),
        "path": ("path", True),
        "use": ("use", True),
        "human": ("human", True),
        "get_likes": ("get_likes", True),
        "like": ("like", True),
        "unlike": ("like", True),
        "get_comments": ("get_comments", True),
        "comment": ("comment", True),
        "donate_click": ("donate_click", True),
        "start_view": ("start_view", True),
        "page": ("page", "html"),
        "connect_page": ("connect_page", "html"),
        "card": ("card", "png"),
    }

    def return_string(self, cont):
        return cont.encode("utf-8")

    def log(self, message):
        print(message, file=self.environ['wsgi.errors'])

    def logme(self, message):
        # requests of crawlers and scripts are marked, "[1.2.3.4] [crawler GPTBot]: ...", so that the lines of people
        # can be told apart (grep -v "\\[crawler")
        crawler = crawler_name(self.environ.get("HTTP_USER_AGENT", ""))
        mark = f" [crawler {crawler}]" if crawler else ""
        # the site the visitor came from, as the page sends it with the first network request of a visit: "[via www.google.com]"
        via = re.sub(r"[^a-z0-9.-]", "", str(self.pars.get("via", "") or "").lower())[:60]
        if via:
            mark += f" [via {via}]"
        # "[auto]": the browser says it is driven by a program (navigator.webdriver; the page sends auto=1 then)
        if str(self.pars.get("auto", "")) == "1":
            mark += " [auto]"
        # "[human]": the page has loaded the Google tag for this browser, so the visit is one that Google Analytics
        # counts (after the first movement, key or touch, at once on a later visit; the page sends human=1 then)
        if str(self.pars.get("human", "")) == "1" and not crawler:
            mark += " [human]"
        # the User-Agent of a browser, "[agent Mozilla/5.0 ...]": a crawler that poses as a browser shows as many
        # addresses with one and the same agent (crawlers that name themselves are marked above, without it)
        if not crawler:
            mark += f" [agent {re.sub(r'[^ -Z^-~]', '', self.environ.get('HTTP_USER_AGENT', ''))[:200]}]"
        search_log.info(f"{datetime.datetime.now()} [{self.ip}]{mark}: {clean_for_log(message)}")

    def posing(self, known):
        """Why this page request is not from the browser its User-Agent names, or "" (known: the address asked for
        something in the last KNOWN_FOR seconds). Only Chrome and Firefox agents are judged (too-many-pages: every browser); a crawler that names
        itself is never refused here, except one that names Google from elsewhere.
        no-sec-fetch: Chrome from 80 and Firefox from 90 send Sec-Fetch-Mode with every request; without it the
            program only copied the User-Agent.
        no-upgrade: a browser that opens a page (Sec-Fetch-Mode: navigate) sends Upgrade-Insecure-Requests.
        unknown-referrer: the request says it follows a link on a pubScan page, from an address that has not asked
            for anything before. In a browser the links of the page are followed by its scripts, without a page
            request; a person who opens one in a new tab is known from the page before (answered 429).
        no-reload: the same request again from an address that was refused as unknown-referrer. A person loads the
            page again: the browser's reload sends Cache-Control, and the link of the refusal page sends no
            referrer; the program repeats the request as it was (answered 429). A script call or a reload of the
            address ends this.
        crowded-network: Chrome on a Linux desktop without a cookie, from a network that several such addresses came
            from in the last hours (NewcomerNetworks; answered 429). The refusal page sets a cookie: a person who
            loads the page again passes, and so does everybody who has been on pubScan before. Not for the start page.
            The cookie is set by the click on the link of the refusal page, not by the page: set by the page, the
            program had it two seconds later (it repeats a refused request in the same browser) and passed.
        save-data: a browser that is not on a phone (the program invents desktops: "Kubuntu; Linux x86_64") and sends Save-Data (the data saver of Chrome on phones, long gone from the
            desktop). In 19 hours of the page log only one program sent it: 558 requests from 264 addresses in
            90 minutes on 17 December 2026, entering by the start page and opening authors from there with made-up
            agents ("QuarkPC", "ZZ; Linux i686"); answered 429 with the refusal page, the start page included.
        fetched-by-script: the page of an author or a topic asked for by the script of another site
            (Sec-Fetch-Mode: cors, Sec-Fetch-Site: cross-site): nobody is looking at it (403).
        typed-with-referrer: Sec-Fetch-Site: none (the address was typed or came from a bookmark) together with a
            Referer (of another site, or of pubScan since the evening of 17 December): a browser sends no Referer then, and "cross-site" when a link of another
            site is followed. The programs add "https://www.google.com/" or another address to look like a
            visitor from there (answered 429 with the refusal page; not for the start page). A browser that
            restores its tabs sends this too: only the cookie of the refusal page's link lets a request pass
            (any cookie did at first; the program then came with one of its own).
        old-browser: Chrome on a desktop, a version below OLD_CHROME, without a cookie and without a referrer, not
            the start page (answered 429 with the refusal page, whose link sets the cookie: a person with an old
            browser clicks once). 17 December 2026: 46,000 such requests an hour from 105,000 addresses, each once,
            as Chrome 110 to 146 on a Mac, with complete headers; a browser updates itself, a list of agents does not.
        not-google: the User-Agent names a crawler of Google and the address is not Google's (from_google; 429, the
            start page included).
        too-many-pages: more than BUSY_LIMIT pages in an hour without a cookie from one browser (User-Agent and
            language) at one address (BusyBrowsers; answered 429 with the refusal page, whose link sets the cookie:
            a person who uses the same browser behind the same address clicks once). Safari is judged here too.
        odd-encoding: Accept-Encoding written without a space after the comma ("zstd,gzip,deflate,br"); Chrome and
            Firefox write "gzip, deflate, br, zstd"."""
        e = self.environ
        agent = e.get("HTTP_USER_AGENT", "")
        if GOOGLE_AGENT.search(agent) and not from_google(self.ip):
            return "not-google"
        if crawler_name(agent):
            return ""
        if (not e.get("HTTP_COOKIE") and BUSY_AGENT.search(agent) and "compatible;" not in agent
                and busy_browsers.busy(self.ip, agent, e.get("HTTP_ACCEPT_LANGUAGE", ""))):
            return "too-many-pages"
        browser = re.search(r"(Chrome|Firefox)/(\d+)", agent)
        if not browser:
            return ""
        mode = e.get("HTTP_SEC_FETCH_MODE", "")
        if not mode and int(browser.group(2)) >= (80 if browser.group(1) == "Chrome" else 90):
            return "no-sec-fetch"
        if mode == "navigate" and not e.get("HTTP_UPGRADE_INSECURE_REQUESTS"):
            return "no-upgrade"
        if re.search(r",\S", e.get("HTTP_ACCEPT_ENCODING", "")):
            return "odd-encoding"
        # the two rules below held for the pages of authors and topics only until 18 December 2026 (the start page was
        # never refused): the program then entered by the start page with these headers, 12,000 requests in 13 hours,
        # none with a cookie, and went on from there as a known address
        if e.get("HTTP_SAVE_DATA") and not re.search(r"Android|iPhone|iPad|Mobile", agent) and "seen=1" not in e.get("HTTP_COOKIE", ""):
            return "save-data"
        if mode in ("cors", "no-cors") and e.get("HTTP_SEC_FETCH_SITE") == "cross-site":
            return "fetched-by-script"
        if (mode == "navigate" and e.get("HTTP_SEC_FETCH_SITE") == "none" and re.match(r"https?://", e.get("HTTP_REFERER", ""))
                and "seen=1" not in e.get("HTTP_COOKIE", "")):
            return "typed-with-referrer"
        if (browser.group(1) == "Chrome" and int(browser.group(2)) < OLD_CHROME and not e.get("HTTP_COOKIE") and not e.get("HTTP_REFERER")
                and re.search(r"Macintosh|Windows NT|X11", agent) and self.pars.get("path", "").strip("/") not in ("", "index.html")):
            return "old-browser"
        if (browser.group(1) == "Chrome" and CROWD_AGENT in agent and not e.get("HTTP_COOKIE")
                and self.pars.get("path", "").strip("/") not in ("", "index.html") and newcomer_networks.crowded(self.ip)):
            return "crowded-network"
        if e.get("HTTP_SEC_FETCH_SITE") == "same-origin" and e.get("HTTP_REFERER", "").startswith(SITE_URL + "/"):
            # not judged by its referrer: the start page (the logo of every page is a plain link to it; the programs
            # follow the links to authors) and a browser that sends a cookie (it has run the scripts of a page before;
            # the programs send none). A tab left open for more than KNOWN_FOR seconds and then loaded again, or its
            # logo clicked, is such a request from an unknown address (17 December 2026).
            if e.get("HTTP_COOKIE") or self.pars.get("path", "").strip("/") in ("", "index.html"):
                return ""
            if not known:
                if not recent_addresses.is_refused(self.ip):
                    return "unknown-referrer"
                if not e.get("HTTP_CACHE_CONTROL"):
                    return "no-reload"
        return ""

    def foreign_call(self):
        """True for a script or data call that says it is made by Chrome or Firefox from a page of another site
        (Referer). The scripts of pubScan make these calls from pubScan's pages only. On 18 December 2026 8,800
        such calls in 8 hours named www.google.org, www.yandex.org, www.baidu.org, www.bing.org, www.yahoo.org or
        www.aocr.org, and none anything else: a program that sends an invented Referer with every request. Each call
        made its address known (RecentAddresses), and the page requests that followed passed. Answered 403; not
        for /card pictures, which other sites may show."""
        e = self.environ
        agent = e.get("HTTP_USER_AGENT", "")
        referer = e.get("HTTP_REFERER", "")
        if not re.match(r"https?://", referer) or referer == SITE_URL or referer.startswith(SITE_URL + "/"):
            return False
        if re.match(r"https?://(localhost|127\.0\.0\.1)[:/]", referer):
            return False
        return bool(re.search(r"(Chrome|Firefox)/\d", agent)) and not crawler_name(agent)

    def log_page(self, path, verdict="ok"):
        """One line of the page log (see pages_log) for this request."""
        e = self.environ
        field = lambda name, length: re.sub(r"[^ -~]", "", e.get(name, ""))[:length] or "-"
        names = ",".join(sorted(k[5:].lower() for k in e if k.startswith("HTTP_")))[:400]
        pages_log.info("\t".join([str(datetime.datetime.now()), self.ip, e.get("REQUEST_METHOD", "-"), re.sub(r"[^!-~]", "", path)[:120] or "/",
                                  field("HTTP_SEC_FETCH_MODE", 20), field("HTTP_SEC_FETCH_SITE", 20), field("HTTP_SEC_FETCH_DEST", 20), field("HTTP_SEC_FETCH_USER", 5),
                                  field("HTTP_SEC_CH_UA", 120), field("HTTP_ACCEPT_LANGUAGE", 40), field("HTTP_ACCEPT", 60), field("HTTP_ACCEPT_ENCODING", 40),
                                  field("HTTP_UPGRADE_INSECURE_REQUESTS", 3), field("HTTP_REFERER", 120), field("HTTP_USER_AGENT", 200), names, verdict]))

    def __init__(self, environ, start_response):
        self.environ = environ
        self.start_response = start_response
        self.ip = client_ip(environ)
        self.pars = self.parse_fields(environ)
        self.status = "200 OK"      # a handler may set another status for its answer (page: 404 for an address that names nobody) ...
        self.status_headers = []    # ... and headers that go with that status

    def start(self, status, headers):
        """Starts the answer. Every answer tells the browser to use https for this site from now on (HSTS, for a year;
        not for subdomains): the site is reached through the https proxy only, and plain http is redirected there."""
        return self.start_response(status, list(headers) + [HSTS])

    def parse_fields(self, environ):
        """Parameters come from the query string only; request bodies are never read.
        The first value of a repeated parameter wins; values are length-capped."""
        pars = {}
        try:
            parsed = urllib.parse.parse_qs(environ.get("QUERY_STRING", ""), max_num_fields=MAX_QUERY_FIELDS)
        except ValueError: # more than MAX_QUERY_FIELDS parameters
            return pars
        for key, values in parsed.items():
            if values:
                pars[key] = values[0][:MAX_PARAM_LENGTH]
        return pars

    def error(self, status, message, extra_headers=()):
        """Error response as one JSON line (the frontend shows "instruction": "error" lines in its log)."""
        headers = [('Content-type', 'application/json; charset=utf-8'), ('X-Content-Type-Options', 'nosniff')] + list(extra_headers)
        self.start(status, headers)
        yield self.return_string(json.dumps({"instruction": "error", "description": f"Error: {message}"}) + "\n")

    def __iter__(self):
        method = self.environ.get("REQUEST_METHOD", "GET")
        if method not in ("GET", "HEAD"):
            yield from self.error("405 Method Not Allowed", "method not allowed, use GET", [("Allow", "GET, HEAD")])
            return

        action = self.pars.get("action", "version")
        spec = self.ACTIONS.get(action)
        if spec is None:
            yield from self.error("404 Not Found", "requested action not found")
            return
        handler_name, is_json = spec
        content_type = 'image/png' if is_json == "png" else 'text/html; charset=utf-8' if is_json == "html" else 'application/json; charset=utf-8' if is_json else 'text/plain; charset=utf-8'
        headers = [('Content-type', content_type), ('X-Content-Type-Options', 'nosniff')]
        if is_json == "html":
            headers.append(('Cache-Control', 'no-cache'))   # as for the static page: browsers ask before reusing a copy
        if is_json == "png":
            headers.append(('Cache-Control', 'public, max-age=86400'))   # the sites that show link previews keep their own copy anyway
        if action in ("get_likes", "like", "unlike", "donate_click", "start_view", "use", "human", "get_comments", "comment"):
            headers.append(('Cache-Control', 'no-store'))

        known = recent_addresses.is_known(self.ip)
        if action not in ("page", "card", "connect_page") and REFUSE_POSING and self.foreign_call():
            try:
                self.log_page("(" + re.sub(r"[^a-z_]", "", str(action))[:30] + ")", "foreign-call")
            except Exception:
                pass
            self.start("403 Forbidden", [('Content-type', 'text/plain; charset=utf-8'), ('Cache-Control', 'no-store')])
            if method != "HEAD":
                yield self.return_string("refused")
            return
        if action not in ("page", "connect_page"):
            recent_addresses.touch(self.ip)
            recent_addresses.admit(self.ip)          # a script or data call: a browser is running the page
        if action == "page":
            verdict = self.posing(known) or "ok"
            try:
                self.log_page(urllib.parse.unquote(self.pars.get("path", "")), verdict)
            except Exception:
                pass
            if verdict == "ok":
                recent_addresses.touch(self.ip)      # only a served page makes the address known
            if verdict == "unknown-referrer":
                recent_addresses.refuse(self.ip)
            elif verdict == "ok" and self.environ.get("HTTP_CACHE_CONTROL"):
                recent_addresses.admit(self.ip)      # a reload
            if verdict != "ok" and REFUSE_POSING:
                later = verdict in ("unknown-referrer", "no-reload", "crowded-network", "old-browser", "typed-with-referrer", "save-data", "not-google", "too-many-pages")
                self.start("429 Too Many Requests" if later else "403 Forbidden", [('Content-type', 'text/html; charset=utf-8'), ('Cache-Control', 'no-store')] + ([("Retry-After", "3")] if later else []))
                if method != "HEAD":
                    yield self.return_string(REFUSED_PAGE)
                return

        if method == "HEAD": # headers only, no work. Only a page is put together (and not sent), so that its address
            # gets the status a GET gets (404 for an address that names nobody); HEAD requests are rare
            if action == "page":
                self.page()
            self.start(self.status, headers + self.status_headers)
            return

        slot = False
        try:
            if action == "get_author_network":
                slot = network_limiter.acquire(self.ip)
                if not slot:
                    yield from self.error("503 Service Unavailable", "the server is busy, please retry in a few seconds", [("Retry-After", "5")])
                    return
            try:
                body = getattr(self, handler_name)() # validates the parameters, returns the response iterable
            except BadRequest as e:
                yield from self.error("400 Bad Request", str(e))
                return
            except NotFound as e:
                yield from self.error("404 Not Found", str(e))
                return
            except Redirect as e:
                self.start("302 Found", [("Location", str(e)), ("Cache-Control", "no-store")])
                return
            except Busy:
                yield from self.error("503 Service Unavailable", "the server is busy, please retry in a few seconds", [("Retry-After", "5")])
                return
            self.start(self.status, headers + self.status_headers)
            yield from body
        finally:
            if slot: # also runs when the client disconnects (the generator is closed)
                network_limiter.release(self.ip)

    def version(self):
        status_string = f"""pubscan v3.5 {datetime.datetime.now()}
"""
        return [self.return_string(status_string)]

    def like_id(self):
        """The random id the page made for this browser (32 hex characters), or "" when none or another value is sent."""
        value = str(self.pars.get("b", "") or "")
        return value if re.fullmatch(r"[0-9a-f]{32}", value) else ""

    def donate_click(self):
        """A click on a donation link of the page (the banner of the start page, the footer, the About text, the end
        of the start page): written to the search log as "pubscan donate: <place>", nothing else is kept. The page
        sends it when the link is clicked; the link itself leads to the payment page of Stripe."""
        place = self.pars.get("place", "")
        self.logme("pubscan donate: " + (place if place in DONATE_PLACES else "other"))
        return [self.return_string('{"ok": true}\n')]

    def use(self):
        """What a visitor did on the page of a network: written to the search log as "pubscan use: <what>", nothing
        else is kept (no author, no publication). what: node, edge (a click on a co-author or on a link of the
        network), open (the button "Open the network of ..." of a selected co-author), double (a double click on a
        co-author, which opens the network too), similar (a click on a similar researcher), coauthor (a click in the
        list of co-authors), paper (desktop: a publication marked, its authors stand out in the network), pub (a
        publication opened), list (phone: the list of publications opened), share, connect (the link to the Connect
        page under an author's publications).
        Counted per day they show which parts of the page are used."""
        what = self.pars.get("what", "")
        self.logme("pubscan use: " + (what if what in USE_EVENTS else "other"))
        return [self.return_string('{"ok": true}\n')]

    def human(self):
        """The page has just loaded the Google tag (at the first movement of the pointer, key, wheel or touch, at once
        on a later visit): written to the search log as "[human] ...: pubscan human: <address of the
        page>", nothing else is kept. The requests the page makes from then on carry human=1 and are marked "[human]"
        too; the first request of a desktop visit comes before anything has moved, and this line is what marks it."""
        self.pars["human"] = "1"
        self.logme("pubscan human: " + clean_for_log(self.pars.get("page", ""), 120))
        return [self.return_string('{"ok": true}\n')]

    def start_view(self):
        """A view of the start page: written to the search log as "pubscan start: <from>[ <part>]", nothing else is
        kept. The page sends it when the start page is shown: from says where the visitor came from (direct = address
        typed or bookmark, site = another site, named by via; author, topic, start = a page of pubScan; back = Back or
        Forward; reload), part the place asked for (topics, about: the links #topics and #about; list: a table of
        authors or a list of topics). Counted per day they show whether the start page is found."""
        origin = self.pars.get("from", "")
        part = self.pars.get("part", "")
        self.logme("pubscan start: " + (origin if origin in START_FROM else "other") + (" " + part if part in START_PARTS else ""))
        return [self.return_string('{"ok": true}\n')]

    def get_likes(self):
        """Number of likes of the site, and whether this browser has given one."""
        return [self.return_string(json.dumps(likes.state(self.like_id())) + "\n")]

    def like(self):
        """A like from the heart in the page header, or (action unlike) a like taken back with a second click. Only the page's own script can send it: the request must
        carry the header X-Pubscan-Like, which a link or an image on another site cannot set, and crawlers
        and scripts are not counted."""
        if self.environ.get("HTTP_X_PUBSCAN_LIKE") != "1":
            raise BadRequest("likes are given with the heart on the page")
        who = self.like_id()
        if not who:
            raise BadRequest("the like carries no browser id")
        if crawler_name(self.environ.get("HTTP_USER_AGENT", "")):
            return [self.return_string(json.dumps(likes.state(who)) + "\n")]
        try:
            state = likes.remove(who) if self.pars.get("action") == "unlike" else likes.add(who)
        except (OSError, TypeError) as e:
            self.log(f"like not stored: {e}")
            state = likes.state(who)
        return [self.return_string(json.dumps(state) + "\n")]

    def get_comments(self):
        """The comments shown at the bottom of the start page, newest first, and the comments of this browser that
        still wait to be released."""
        return [self.return_string(json.dumps(comments.state(self.like_id())) + "\n")]

    def comment(self):
        """A comment written on the start page (name, text): stored in comments.tab (comments.py), written to the
        search log as "pubscan comment: <id>". Like a like, only the page's own script can send it (header
        X-Pubscan-Comment, the browser's id), and crawlers and scripts are refused. An answer {"refused": reason}
        tells the visitor why a comment was not taken."""
        if self.environ.get("HTTP_X_PUBSCAN_COMMENT") != "1":
            raise BadRequest("comments are written on the start page")
        who = self.like_id()
        if not who:
            raise BadRequest("the comment carries no browser id")
        if crawler_name(self.environ.get("HTTP_USER_AGENT", "")):
            raise BadRequest("comments are written on the start page")
        try:
            number, state = comments.add(who, self.pars.get("name", ""), self.pars.get("text", ""), self.ip)
            self.logme(f"pubscan comment: {number}")
        except comments_module.Refused as e:
            state = dict(comments.state(who), refused=str(e))
        except (OSError, TypeError) as e:
            self.log(f"comment not stored: {e}")
            state = dict(comments.state(who), refused="the comment could not be stored, please try again later")
        return [self.return_string(json.dumps(state) + "\n")]

    def get_update_date(self):
        """The date of the OpenAlex release the data comes from ("YYYY-MM-DD", shown at the bottom of the page); for a
        graph built without it, when the publications were taken from the snapshot ("YYYY-MM-DD HH:MMh")."""
        try:
            release = GRAPH.meta.get("openalex_release") or ""
            update_str = release if release else GRAPH.meta["source_mtime"][:16] + "h"
            yield self.return_string(update_str + "\n")
        except Exception as e:
            self.logme(f"error reading the data date: {e}")
            yield self.return_string("\n")

    def parse_year(self, key):
        # optional publication year filter (inclusive); only 4-digit values are accepted, anything else = no bound
        val = sanitize_value(self.pars.get(key, "") or "")
        return int(val) if len(val)==4 and val.isascii() and val.isdigit() else None   # isdigit() alone also holds for "²", which int() refuses

    def get_author_network(self):
        if GRAPH is not None:
            GRAPH.refresh_exclusions() # openalex/exclusions.tab: a new line takes effect without a restart
        query = self.pars.get("author", "")
        if len(query) > MAX_AUTHOR_LENGTH:
            raise BadRequest(f"author parameter longer than {MAX_AUTHOR_LENGTH} characters")
        search = sanitize_value(unidecode(query).lower())
        tokens = search.split()
        orcid = tokens[-1].upper() if tokens else "" # ORCID check digit can be "X"; the search string was lowercased above
        if not ORCID_RE.match(orcid):
            orcid = None # not an ORCID: empty network without touching the database
        year_from = self.parse_year("year_from")
        year_to = self.parse_year("year_to")
        if year_from is not None and year_to is not None and year_from > year_to:
            year_from, year_to = year_to, year_from
        self.logme(f"pubscan search: {search}")
        if GRAPH is None:
            raise BadRequest("the publication data is not available on this server")
        return self.author_network(search, orcid, year_from, year_to)

    def author_network(self, search, center_id, year_from, year_to):
        """Co-authorship network of one author from the memory-mapped graph: publication lists are int32
        slices (newest first), the author lists of a publication are id slices in the paper's order, names
        come from the name blob and years from the per-publication year array."""
        G = GRAPH
        year_filter = year_from is not None or year_to is not None
        def year_ok(year):
            if not isinstance(year, int):
                return False
            if year_from is not None and year < year_from:
                return False
            if year_to is not None and year > year_to:
                return False
            return True
        year_label = f"{year_from or ''}-{year_to or ''}"

        def progress(description):
            return self.return_string(json.dumps({"instruction": "progress", "description": description}) + "\n")

        yield progress(f"looking up the publications of {search}")

        center = G.lookup(center_id) if center_id is not None else None
        if center is None:
            if center_id is None:
                yield progress("the search must end with an ORCID iD (select an author from the suggestions)")
            else:
                yield progress(f"found 0 publications for {center_id}")
            yield self.return_string(json.dumps({"nodes_all": [], "edges_all": [], "instruction": "data"}) + "\n")
            return

        center_id = G.orcid(center) # stored spelling of the ORCID becomes the center id
        center_pubs = G.pubs(center)[:MAX_PUBS_PER_AUTHOR].tolist()
        center_years = year_span(G.year(pub) for pub in center_pubs) # the years a year filter can choose from (ends of the year slider)
        if not year_filter:
            center_pubs = center_pubs[:200] # maximum 200 publications for center

        yield progress(f"found {len(center_pubs)} publications for {center_id}")

        capped = {}   # author id -> the author's newest publications (int32 array, newest first, at most MAX_PUBS_PER_AUTHOR)
        order = []    # author ids in order of first appearance
        center_kept = []
        for index, pub in enumerate(center_pubs):
            if len(center_kept) >= 200:
                break
            if index % 20 == 0:
                yield progress(f"obtaining the authors of publication {index + 1} of {len(center_pubs)} ({int(index/len(center_pubs)*100)} % done)")
            if year_filter and not year_ok(G.year(pub)):
                continue
            center_kept.append(pub)
            for aid in G.authors(pub).tolist():
                if aid not in capped:
                    capped[aid] = G.pubs(aid)[:MAX_PUBS_PER_AUTHOR]
                    order.append(aid)

        group_len = {} # the group colour is assigned from the unfiltered list, n from the filtered one
        if year_filter:
            yield progress(f"year filter {year_label}: {len(center_kept)} of {len(center_pubs)} center publications kept")
            if center in capped:
                group_len[center] = len(capped[center])
                capped[center] = np.array(center_kept, dtype=np.int32)

        authors = [aid for aid in order if len(capped[aid]) >= 1]

        yield progress(f"generating network with {len(authors)} authors")

        weights = {}         # publication -> its fractional weight, looked up once
        def pair_weight(common):
            """Fractional weight of a set of shared publications. math.fsum is exact, so the result does not
            depend on the order of the publications (equal weights stay equal, whatever the numbering)."""
            for p in common:
                if p not in weights:
                    weights[p] = paper_weight(G.authors_count(p))
            return math.fsum(weights[p] for p in common)

        # shared publications of every candidate with the center: a candidate of a large collaboration paper has
        # thousands of fellow candidates, so this step works on the arrays and builds no Python sets
        center_sorted = np.sort(capped[center]) if center in capped else np.zeros(0, dtype=np.int32)
        nodes_cdegree = {}   # shared publications with the center
        nodes_weight = {}    # their fractional weight (see paper_weight)
        for aid in authors:
            if aid == center:
                continue
            common = np.intersect1d(center_sorted, capped[aid], assume_unique=True)
            if common.shape[0]:
                nodes_cdegree[aid] = int(common.shape[0])
                nodes_weight[aid] = pair_weight(common.tolist())

        yield progress("sorting nodes by co-authorship weight with center (shared publications, each weighted by 1/(authors-1)) [descending]")
        temp_sorted = sorted(((nodes_weight.get(aid, 0.0), nodes_cdegree.get(aid, 0), aid) for aid in authors if aid != center),
                             key=lambda x: (x[0], x[1]), reverse=True)   # stable: ties keep first-appearance order

        yield progress(f"keeping {max_nodes} most connected nodes to center")
        kept = [center] if center in capped and len(capped[center]) >= 1 else []
        for weight, degree, aid in temp_sorted:
            if len(kept) < max_nodes and degree > 0:
                kept.append(aid)
        author_sets = {aid: set(capped[aid].tolist()) for aid in kept}   # the pairwise step only concerns the kept nodes

        def node_rec(aid):
            n = len(capped[aid])
            g = group_len.get(aid, n)
            group = "g3" if g > 100 else "g2" if g > 50 else "g1" if g > 10 else "g0"
            rec = {"id": G.orcid(aid), "label": G.name(aid), "group": group, "size": 20, "n": n}
            affiliation = G.affiliation(aid)   # main affiliation (db_affiliations.py): shown with the publication list
            if affiliation:
                rec["aff"], rec["cc"], rec["aff_year"] = affiliation
            return rec
        nodes_all = [node_rec(aid) for aid in kept]

        pair_common = []
        for a1, a2 in combinations(kept, 2):
            common = author_sets[a1] & author_sets[a2]
            if len(common) > 0:
                pair_common.append((a1, a2, common))

        if year_filter and pair_common:
            yield progress(f"year filter {year_label}: applying it to the co-author publications")
            filtered = []
            for a1, a2, common in pair_common:
                common = {p for p in common if year_ok(G.year(p))}
                if common:
                    filtered.append((a1, a2, common))
            pair_common = filtered

        edges_all = []
        for a1, a2, common in pair_common:
            num_common = len(common)
            weight = pair_weight(common)
            edges_all.append({"from": G.orcid(a1), "to": G.orcid(a2), "width": edge_width(weight), "label": f"{num_common}", "common": num_common, "weight": round(weight, 3)})

        yield progress("keeping all edges to centre + 100 others most heavy + sampling randomly others to reach max edges")

        if len(edges_all) > max_edges:
            edges_A = [e for e in edges_all if center_id in (e["from"], e["to"])]
            edges_rest = [e for e in edges_all if center_id not in (e["from"], e["to"])]
            edges_rest.sort(key=lambda x: (x["weight"], x["common"]), reverse=True)
            edges_B = edges_rest[:100]
            edges_all = edges_A + edges_B
            edges_C = sample_edges(edges_rest[100:], max(max_edges - len(edges_all), 0), center_id)
            edges_all = edges_all + edges_C

        yield progress("network construction on server complete, sending data over")
        n_coauthors = sum(1 for aid in authors if aid != center)   # all co-authors on these publications; the network shows the strongest of them
        yield self.return_string(json.dumps({"nodes_all": nodes_all, "edges_all": edges_all, "years": center_years, "n_coauthors": n_coauthors, "instruction": "data"}) + "\n")
        yield progress(f"{len(nodes_all)} author nodes and {len(edges_all)} co-author edges")

    def get_author_publications(self):
        """Publications of one author (author=ORCID) or shared by two (author + coauthor), with the
        optional year filter. Called when a node or an edge is clicked, so the network response does
        not have to carry every publication list. sort=citations: the most cited first instead of the newest."""
        if GRAPH is not None:
            GRAPH.refresh_exclusions()
        author = self.parse_orcid("author")
        coauthor = self.parse_orcid("coauthor") if self.pars.get("coauthor", "") else None
        year_from = self.parse_year("year_from")
        year_to = self.parse_year("year_to")
        if year_from is not None and year_to is not None and year_from > year_to:
            year_from, year_to = year_to, year_from
        return self.author_publications_body(author, coauthor, year_from, year_to, self.pars.get("sort", "") == "citations")

    def parse_orcid(self, key):
        value = sanitize_value(unidecode(self.pars.get(key, "")[:MAX_AUTHOR_LENGTH])).upper()
        if not ORCID_RE.match(value):
            raise BadRequest(f"{key} must be an ORCID iD")
        return value

    def capped_pubs(self, orcid):
        """The newest MAX_PUBS_PER_AUTHOR publications of an author (internal numbers, newest first)."""
        aid = GRAPH.lookup(orcid)
        return GRAPH.pubs(aid)[:MAX_PUBS_PER_AUTHOR].tolist() if aid is not None else []

    def author_publications_body(self, author, coauthor, year_from, year_to, by_citations=False):
        """One JSON line: the list of publications, newest first, each {"id": OpenAlex work id, "pmid", "doi",
        "title", "pub_year", "cited"} (cited: citations in OpenAlex; pmid and doi are null when the publication has none; a DOI is only stored for
        publications without a PubMed id, whose link it is).
        With nodes=<ORCID,ORCID,...> (the authors in the network on screen, sent by the page on a desktop) every
        publication also has "n_authors", its number of authors with an ORCID iD, and "nodes", the positions in that
        list of those who are among them: the page shows both, and a click on the publication makes them stand out.
        by_citations (sort=citations): the most cited first, of equally cited ones the newest. For one author these are
        the most cited of all the publications, not of the newest MAX_PUBS_PER_AUTHOR: the list of an author with more
        than that then holds other publications than the list by year. The publications shared by two authors are the
        same in both orders, those behind the edge."""
        if GRAPH is None:
            raise BadRequest("the publication data is not available on this server")
        by_citations = by_citations and CITATIONS is not None
        if by_citations and coauthor is None:
            aid = GRAPH.lookup(author)
            pubs = GRAPH.pubs(aid).tolist() if aid is not None else []      # all of them, newest first
        else:
            pubs = self.capped_pubs(author) # newest first, at most MAX_PUBS_PER_AUTHOR
        if coauthor is not None:
            other = set(self.capped_pubs(coauthor))
            pubs = [p for p in pubs if p in other] # same intersection as the edge weight in the network
        if year_from is not None or year_to is not None:
            def inside(year):
                if year is None:
                    return False
                if year_from is not None and year < year_from:
                    return False
                if year_to is not None and year > year_to:
                    return False
                return True
            pubs = [p for p in pubs if inside(GRAPH.year(p))]
            if coauthor is None and not by_citations: # the center node of a filtered network keeps at most 200 publications
                pubs = pubs[:200]
        if by_citations and pubs:
            order = np.argsort(-CITATIONS.of_publications(pubs), kind="stable")      # stable: of equally cited ones the newest first
            limit = MAX_PUBS_PER_AUTHOR if coauthor is not None or (year_from is None and year_to is None) else 200
            pubs = [pubs[i] for i in order[:limit].tolist()]
        records = publication_records(pubs)
        shown = {}           # author id -> position in the list of the page
        for i, orcid in enumerate(self.pars.get("nodes", "").split(",")[:MAX_LIST_NODES]):
            aid = GRAPH.lookup(orcid) if ORCID_RE.match(orcid.upper()) else None
            if aid is not None:
                shown[aid] = i
        if shown:
            ids = np.array(sorted(shown), dtype=np.int32)
            for p, record in zip(pubs, records):
                authors = GRAPH.authors(p)
                record["n_authors"] = int(authors.shape[0])
                record["nodes"] = [shown[a] for a in np.intersect1d(authors, ids).tolist()]
        yield self.return_string(json.dumps(records)+"\n")

    # ---- the page itself, for the address of an author or a topic

    def page(self):
        """web/index.html as it is sent for the start page and for the address of an author (/<Name>_<ORCID>,
        /<ORCID>) or a topic (/topic/<Name>). The web server sends these addresses here (path=<the address path>).
        The page of an author or a topic comes with a head of its own (title, description, canonical address, Open
        Graph fields) and with its content already in it: the list of a topic, the publications, topics and
        co-authors of an author, with links to the pages of those authors and topics (see pages.py). Search engines,
        link previews and programs that run no scripts then see different pages, connected by links, instead of one
        empty page under millions of addresses; in a browser the scripts of the page take over as before. An
        address that names nobody (no such topic; no such ORCID iD, or one that is hidden or has no publication) is
        answered with the plain page, marked noindex, and with the status 404 Not Found: a search engine then drops
        the address instead of keeping it as one more copy of the start page. While the data that would tell is not
        loaded the status is 503 (try again later), because nothing is known about the address then. Two kinds of
        pages are sent whole and with the status 200, but marked noindex as well: the page of an author with a small
        network (fewer than MIN_INDEX_COAUTHORS co-authors in the data, as top_coauthors counts them, down to the single
        node of an author without any), and the list of a keyword (an address that no topic or subfield shares)."""
        path = urllib.parse.unquote(self.pars.get("path", ""))[:MAX_AUTHOR_LENGTH + 40].strip("/")
        template = page_template()
        head, slots, index = None, None, True
        if path == "":   # the start page
            head = {"url": SITE_URL + "/"}
        elif path.startswith("topic/"):
            name = path[len("topic/"):].replace("_", " ").strip()
            term = TOPICS.named(name) if TOPICS is not None else None   # (the whole name: a suggestion is made from its first words only)
            if term:
                head = {"title": f"{term['name']}: top authors and researchers | pubScan",
                        "description": f"Top researchers in {term['name']} ({pages_module.topic_kind_label(term)}): the most cited authors on the topic, with citations adjusted for the number of "
                                       f"authors, and the authors publishing most on it, out of {term['n_authors']:,} researchers and {term['n_pubs']:,} publications. Open their co-authorship networks on pubScan.",
                        "url": SITE_URL + pages_module.topic_path(term["name"])}
                index = bool(TOPICS.named_kinds(name) & INDEXED_KINDS)   # the address of a topic or a subfield (a keyword named alike shares it): not the list of a keyword alone
                if not self.pars.get("since") and self.pars.get("sort") not in TOPIC_ORDERS:   # the list of an "active since" address, or one in another order, is fetched by the page
                    slots = pages_module.topic_slots(term, self.topic_authors_data(term["term"]), datetime.date.today().year)
        elif GRAPH is not None:
            orcid = path.rsplit("_", 1)[-1].upper()
            aid = GRAPH.lookup(orcid) if ORCID_RE.match(orcid) else None
            if aid is not None:
                GRAPH.refresh_exclusions()
                pubs = GRAPH.pubs(aid)
                n = int(pubs.shape[0])
                if n > 0 and aid not in GRAPH.hidden:
                    name = GRAPH.name(aid)
                    affiliation = GRAPH.affiliation(aid)
                    place = f" ({affiliation[0]})" if affiliation else ""
                    head = {"title": f"{name}: co-authorship network, papers and scientific collaboration network | pubScan",
                            "description": f"The collaboration network of {name}{place}: {n:,} publication{'s' if n != 1 else ''}, co-authors and collaborators, "
                                           f"with their clusters, topics and joint papers. An interactive co-authorship network (research network, publication network) from OpenAlex and ORCID data, on pubScan.",
                            "url": SITE_URL + pages_module.author_path(name, GRAPH.orcid(aid))}
                    shown = pubs[:MAX_PUBS_PER_AUTHOR].tolist()
                    coauthors, n_coauthors = self.top_coauthors(aid, MAX_PAGE_COAUTHORS)
                    index = n_coauthors >= MIN_INDEX_COAUTHORS   # an author with fewer co-authors in the data has a small network or none (a single node): noindex
                    if card_module is not None and coauthors:   # the picture a link preview shows: the network of this author (action card)
                        head["image"] = f"{SITE_URL}/card/{GRAPH.orcid(aid)}.png"
                        head["image_alt"] = f"The co-authorship network of {name}"
                    n_topics, topics = self.author_topic_list(aid) if TOPICS is not None and TOPICS.has_author_layout else (0, [])
                    chips = self.author_topic_list(aid, "topic", None, pages_module.TOPIC_CHIPS, best=True)[1] if topics else []
                    slots = pages_module.author_slots({
                        "orcid": GRAPH.orcid(aid), "name": name, "affiliation": affiliation, "n_shown": len(shown), "publications": publication_records(shown),
                        "coauthors": [{"orcid": GRAPH.orcid(c), "name": GRAPH.name(c), "n": shared, "weight": weight, "affiliation": GRAPH.affiliation(c)} for c, shared, weight in coauthors],
                        "n_coauthors": n_coauthors, "topics": topics, "n_topics": n_topics, "chips": chips})
        if path != "" and slots is None:   # another address (a topic list "active since", an address that names nobody): without the text of the start page as well
            slots = {"start_text": ""}
        if path != "" and head is None:    # the address names nobody: not found (or not known now: the data is not loaded)
            unknown = TOPICS is None if path.startswith("topic/") else GRAPH is None
            self.status = "503 Service Unavailable" if unknown else "404 Not Found"
            self.status_headers = [("Retry-After", "300")] if unknown else []
        if path != "":   # the parts of the start page that every address would repeat (introduction, donation banner, news,
            # footer, change log: the slots sp_...) are sent with the start page only; the scripts fetch them when needed
            slots = dict(slots or {}, **{name: "" for name in template.slots if name.startswith("sp_")})
        if TOPICS is not None:   # the topic browser of the start page (it is part of every page: the start page is shown when the search field is emptied)
            slots = dict(slots or {}, **pages_module.topic_browser_slots(topic_index()[0]))
        text = pages_module.with_head(template.render(slots), head, index=head is not None and index)
        return [self.return_string(text)]

    def card(self):
        """The share picture of an author (orcid=), a PNG of 1200 x 630: name, affiliation, numbers of publications
        and co-authors, and the network as the page shows it (card.py). It is what the page of the author names as
        og:image, under the address /card/<ORCID>.png, so sites and apps that preview a link show the network of
        that author. Drawn at the first request and kept on disk (Cards); drawing counts as a network build for
        the limits. Only link previews and browsers have a picture drawn: another crawler gets a kept picture or is sent
        to the picture of the site (PREVIEWERS). Every answered request is written to the search log ("pubscan card: ..."): the crawler mark of the line
        names the site that asked (LinkedInBot, Twitterbot, Slackbot ...), which shows where links are shared."""
        orcid = str(self.pars.get("orcid", "") or "").upper()
        if card_module is None or GRAPH is None:
            raise NotFound("no pictures on this server")
        aid = GRAPH.lookup(orcid) if ORCID_RE.match(orcid) else None
        if aid is None:
            raise NotFound("no such author")
        GRAPH.refresh_exclusions()
        n = int(GRAPH.pubs(aid).shape[0])
        if n == 0 or aid in GRAPH.hidden:
            raise NotFound("no such author")
        orcid, name = GRAPH.orcid(aid), GRAPH.name(aid)
        data = cards.get(orcid)
        agent = self.environ.get("HTTP_USER_AGENT", "")
        if data is not None or not crawler_name(agent) or PREVIEWERS.search(agent):   # (not the crawlers that are sent to the picture of the site)
            self.logme(f"pubscan card: {name.lower()} {orcid.lower()}")
        if data is None:
            if crawler_name(agent) and not PREVIEWERS.search(agent):
                raise Redirect(SITE_PICTURE)
            if not network_limiter.acquire(self.ip):
                raise Busy()
            try:
                network = {}
                for line in self.author_network(name.lower(), orcid, None, None):
                    record = json.loads(line)
                    if record.get("instruction") == "data":
                        network = record
                affiliation = GRAPH.affiliation(aid)
                data = card_module.render(network.get("nodes_all") or [], network.get("edges_all") or [], orcid, name,
                                          affiliation[0] if affiliation else None, n, network.get("n_coauthors") or 0)
            finally:
                network_limiter.release(self.ip)
            cards.put(orcid, data)
        return [data]

    def top_coauthors(self, center, limit):
        """([(author id, shared publications, weight), ...] strongest first, number of co-authors) of an author, as
        the network of the author has them: the co-authors are those of the newest 200 publications, their shared
        publications are counted among the newest MAX_PUBS_PER_AUTHOR, and they are ranked by co-authorship weight,
        then by shared publications, then in the order of appearance. (The network counts within the newest
        MAX_PUBS_PER_AUTHOR publications of both authors: for a co-author with more publications than that its
        number can be smaller than the one here.)"""
        G = GRAPH
        pubs = G.pubs(center)[:MAX_PUBS_PER_AUTHOR].tolist()
        ids, weights, listed = [], [], []
        for index, pub in enumerate(pubs):
            authors = G.authors(pub)
            if index < 200:
                listed.append(authors)                     # in the order of the paper: the order of appearance
            authors = np.unique(authors)                   # an author can be listed twice on a publication
            ids.append(authors)
            weights.append(np.full(authors.shape[0], paper_weight(G.authors_count(pub))))
        if not ids:
            return [], 0
        candidates, first = np.unique(np.concatenate(listed), return_index=True)
        keep = candidates != center
        candidates, first = candidates[keep], first[keep]
        ids, weights = np.concatenate(ids), np.concatenate(weights)
        authors, inverse, shared = np.unique(ids, return_inverse=True, return_counts=True)
        weight = np.bincount(inverse, weights=weights, minlength=authors.shape[0])
        at = np.searchsorted(authors, candidates)           # every candidate is among the authors
        shared, weight = shared[at], weight[at]
        order = np.lexsort((first, -shared, -np.round(weight, 9)))[:limit]
        return [(int(candidates[k]), int(shared[k]), float(weight[k])) for k in order], int(candidates.shape[0])

    def author_suggest(self):
        author_name = self.pars.get("author_name", "")[:MAX_SUGGEST_LENGTH]
        query, tokens = build_match_query(author_name)
        return self.suggest_body(query, " ".join(tokens))

    def suggest_body(self, query, author_name):
        yield self.return_string(json.dumps(self.author_suggestions(query, author_name)))

    def author_suggestions(self, query, author_name):
        """Author names ("Name ORCID") matching the FTS prefix query, most promising first. The names as they are
        shown are searched first. When they give fewer than 20, the other spellings OpenAlex knows for an author
        (column alt of the index: "andrej" for the author shown as "A. Seljak") fill the list, behind the direct
        matches."""
        def best(names):
            names = sorted(names, key=lambda name: name_sort(name, author_name))[:20] # choose 20 most promising ones
            return sorted(names, key=len) # shorter first
        direct, others = [], []
        hidden = GRAPH.hidden_orcids if GRAPH is not None else ()   # openalex/hidden_authors.tab
        def shown_names(rows):
            names = [GRAPH.label(row[0]) for row in rows] if GRAPH is not None else [row[0] for row in rows]   # names put right by hand (openalex/names.tab)
            return [name for name in names if name[-19:].upper() not in hidden] if hidden else names
        if query:
            try:
                direct = shown_names(get_conn_names().execute("SELECT name FROM names WHERE name MATCH ? LIMIT 50", (query,)))
            except sqlite3.OperationalError:
                direct = []
            if len(direct) < 20:
                try:   # every column of the index: the name and the other spellings
                    shown = set(direct)
                    others = [name for name in shown_names(get_conn_names().execute("SELECT name FROM names WHERE names MATCH ? LIMIT 50", (query,)))
                              if name not in shown]
                except sqlite3.OperationalError:
                    others = []
        return (best(direct) + best(others))[:20]

    def count_names(self, query):
        """Number of authors whose name, or another spelling of it, matches the FTS query of build_match_query."""
        if not query:
            return 0
        try:
            return int(get_conn_names().execute("SELECT count(*) FROM names WHERE names MATCH ?", (query,)).fetchone()[0])
        except sqlite3.OperationalError:
            return 0

    def author_search(self):
        """All authors matching the text of the search box, for the table of the start page ("Show all N authors"):
        {"q", "n": authors matching, "ranked": how many of them were compared, "authors": [{"orcid", "name",
        "label": "Name ORCID", "n": publications, "aff", "cc", "aff_year", "topics": [names of the main topics]}, ...]}.
        An author named exactly like the text comes first, then the authors with the most publications. Of more than
        MAX_SEARCH_RANKED matches only that many are compared (the index gives them in no useful order): the page
        says so and asks for more of the name."""
        text = self.pars.get("q", "")[:MAX_SUGGEST_LENGTH]
        query, tokens = build_match_query(text)
        n = self.count_names(query)
        names = []
        if n:
            try:
                names = [row[0] for row in get_conn_names().execute("SELECT name FROM names WHERE names MATCH ? LIMIT ?", (query, MAX_SEARCH_RANKED))]
            except sqlite3.OperationalError:
                names = []
        GRAPH.refresh_exclusions()
        found = []                                   # (author id, "Name ORCID")
        for name in names:
            aid = GRAPH.lookup(name[-19:])
            if aid is not None and aid not in GRAPH.hidden:
                found.append((aid, GRAPH.label(name)))
        authors = []
        if found:
            ids = np.fromiter((aid for aid, _ in found), dtype=np.int64, count=len(found))
            counts = (GRAPH.author_pubs_off[ids + 1] - GRAPH.author_pubs_off[ids]).tolist()
            search = " ".join(tokens)
            exact = [0 if " ".join(re.findall(r"[a-z0-9]+", unidecode(name[:-19]).lower())) == search else 1 for _, name in found]
            for k in sorted(range(len(found)), key=lambda k: (exact[k], -counts[k], found[k][1]))[:MAX_SEARCH_AUTHORS]:
                aid, name = found[k]
                record = {"orcid": GRAPH.orcid(aid), "name": name[:-19].strip(), "label": name, "n": int(counts[k]), "topics": []}
                affiliation = GRAPH.affiliation(aid)
                if affiliation:
                    record["aff"], record["cc"], record["aff_year"] = affiliation
                if TOPICS is not None:
                    for t in TOPICS.author_terms_of(aid)[0].tolist():      # strongest term first
                        if TOPICS.terms[t]["kind"] == "topic":
                            record["topics"].append(TOPICS.terms[t]["name"])
                            if len(record["topics"]) == SEARCH_TOPICS:
                                break
                authors.append(record)
        # from=auto: the page opened the table itself, when the search box was left with a text in it
        self.logme(f"pubscan results: {clean_for_log(text)} ({n})" + (" from=auto" if self.pars.get("from", "") == "auto" else ""))
        return [self.return_string(json.dumps({"q": text, "n": n, "ranked": len(found), "authors": authors}, separators=(",", ":")))]

    def suggest(self):
        """Autocomplete of the search box: the best matching topics / keywords (at most SUGGEST_TOPICS), each with
        the authors publishing most on it, or, when no topic matches, the author names matching the typed text
        (name matches are not mixed into a list of topics): {"authors": ["Name ORCID", ...],
        "topics": [term with "authors": [{"orcid", "name", "n", "year"}, ...], ...], "topic": the first of them or
        null, "topic_authors": its authors, "n_authors": all authors whose name matches (the page offers their
        list, action author_search)} (no topics when the topic table is absent)."""
        text = self.pars.get("q", "")[:MAX_SUGGEST_LENGTH]
        if GRAPH is not None:
            GRAPH.refresh_exclusions()
        query, tokens = build_match_query(text)
        authors = self.author_suggestions(query, " ".join(tokens))[:SUGGEST_NAMES]
        n_authors = self.count_names(query)
        topics, n_terms = [], 0
        if TOPICS is not None:
            n_terms, terms = TOPICS.search(text, limit=SUGGEST_TOPICS, max_tokens=MAX_SUGGEST_TOKENS)
            if terms:
                authors = []          # topics found: the list shows them and their top authors, no name matches
            n = SUGGEST_TOPIC_AUTHORS if len(terms) == 1 else SUGGEST_TOPIC_AUTHORS_EACH
            for term in terms:
                _, ids, counts, years = TOPICS.top_authors(term["term"], n, hidden=GRAPH.hidden, leave_out=GRAPH.alone)
                topics.append(dict(term, authors=[{"orcid": GRAPH.orcid(a), "name": GRAPH.name(a), "n": int(c), "year": int(y) if y > 0 else None}
                                                  for a, c, y in zip(ids, counts, years)]))
        first = {k: v for k, v in topics[0].items() if k != "authors"} if topics else None   # "topic", "topic_authors": the answer as it was with one topic
        return [self.return_string(json.dumps({"authors": authors, "topics": topics, "topic": first, "topic_authors": topics[0]["authors"] if topics else [],
                                               "n_terms": n_terms, "n_authors": n_authors}))]     # all terms matching the text (the list shows the first of them)

    # ---- topic search: OpenAlex topics / subfields / keywords -> authors (openalex/db_topics.py)

    def topic_suggest(self):
        """Terms matching the typed text (word prefixes), for the topic autocomplete."""
        if TOPICS is None:
            raise BadRequest("topic search is not available on this server")
        text = self.pars.get("topic", "")[:MAX_SUGGEST_LENGTH]
        return [self.return_string(json.dumps(TOPICS.suggest(text, limit=20, max_tokens=MAX_SUGGEST_TOKENS)))]

    def topic_search(self):
        """All terms (topics, subfields, keywords) matching a text as the suggestions match it, best first:
        {"q", "n": their number, "terms": the best MAX_TOPIC_SEARCH of them, topics and subfields before
        keywords}. For the list of the start page."""
        if TOPICS is None:
            raise BadRequest("topic search is not available on this server")
        text = self.pars.get("q", "")[:MAX_SUGGEST_LENGTH]
        n, terms = TOPICS.search(text, limit=MAX_TOPIC_SEARCH, max_tokens=MAX_SUGGEST_TOKENS)
        terms = [t for t in terms if t["kind"] != "keyword"] + [t for t in terms if t["kind"] == "keyword"]
        return [self.return_string(json.dumps({"q": text, "n": n, "terms": terms}, separators=(",", ":")))]

    def topic_index(self):
        """All topics and subfields by field, for the topic browser of the start page (pages.topic_index())."""
        if TOPICS is None:
            raise BadRequest("topic search is not available on this server")
        return [topic_index()[1]]

    def topic_authors(self):
        """Authors publishing on one term (term=<id> from topic_suggest): {"term": {...}, "authors": [{"orcid", "name", "n",
        "year"}, ...]}, the most cited first (citations adjusted for the number of authors, see citations.py and
        topic_authors_data), with sort=citations by citations that are not adjusted, with sort=publications those with
        the most publications. year_from keeps only authors
        whose newest publication on the term is from that year or later."""
        if TOPICS is None:
            raise BadRequest("topic search is not available on this server")
        value = self.pars.get("term", "")
        if not (value.isascii() and value.isdigit()) or not TOPICS.valid_term(int(value)):
            raise BadRequest("term must be a term id from topic_suggest")
        term = int(value)
        year_from = self.parse_year("year_from")
        source = self.pars.get("from", "")
        order = self.pars.get("sort", "") if self.pars.get("sort", "") in TOPIC_ORDERS else ""
        self.logme(f"pubscan topic: {TOPICS.terms[term]['name']} ({term}) year_from={year_from}" + (f" sort={order}" if order else "") + (f" from={source}" if source in TOPIC_SOURCES else ""))
        return [self.return_string(json.dumps(self.topic_authors_data(term, year_from, order)) + "\n")]

    def topic_authors_data(self, term, year_from=None, order=""):
        """The answer of topic_authors for a term id: {"term", "n_total", "sort", "min_publications", "authors": [{"orcid", "name",
        "n", "year", "cited", "adjusted"}, ...]}: n publications on the term with `cited` citations, `adjusted` when adjusted
        for the number of authors (citations.py). "sort" is the order of the list: "adjusted", the default, and "citations"
        (order "citations"), both among the authors with at least "min_publications" publications on the term;
        "publications" when asked for (order "publications") and when no author is on the list asked for ("fallback":
        the order asked for). "window": [first, last year] when the adjusted citations count the publications of
        these years only, and the minimum of the default order is then one of publications in these years. Without citation data the order is by publications and there is no "sort" and no "cited"."""
        GRAPH.refresh_exclusions()
        # without the hidden authors (openalex/hidden_authors.tab) and those without a co-author, whose network is a single node
        places = []
        n_total, ids, counts, years = TOPICS.top_authors(term, MAX_TOPIC_AUTHORS, year_from, GRAPH.hidden, GRAPH.alone, places)
        rows = None
        if CITATIONS is not None and order != "publications":
            rows = CITATIONS.top_authors(term, MAX_TOPIC_AUTHORS, year_from, GRAPH.hidden, GRAPH.alone, plain=order == "citations")
        by_citations = bool(rows)
        if not by_citations:
            cited, adjusted = CITATIONS.of_places(term, places) if CITATIONS is not None else ([None] * len(ids), [None] * len(ids))
            rows = [(a, c, y, n, w) for a, c, y, n, w in zip(ids, counts, years, cited, adjusted)]
        authors = [{"orcid": GRAPH.orcid(a), "name": GRAPH.name(a), "n": int(c), "year": int(y) if y > 0 else None} for a, c, y, _, _ in rows]
        data = {"term": TOPICS.term_record(term), "n_total": n_total, "authors": authors}
        if CITATIONS is not None:
            data["sort"] = "publications" if not by_citations else "citations" if order == "citations" else "adjusted"
            data["min_publications"] = CITATIONS.min_publications
            if CITATIONS.window:                 # the years whose publications the adjusted citations count
                data["window"] = list(CITATIONS.window)
            if not by_citations and order != "publications":
                data["fallback"] = order or "adjusted"       # the list that was asked for and has no author
            for author, (_, _, _, cited, adjusted) in zip(authors, rows):
                author["cited"] = int(cited)
                if adjusted is not None:
                    author["adjusted"] = int(round(adjusted))
        return data

    def author_topics(self):
        """The terms (topics, subfields, keywords) an author publishes on, most publications first:
        {"author": {"orcid", "name"}, "n_total", "topics": [{"term", "name", "kind", "subfield", "n", "year", "rank", "rank_by", "n_authors"}, ...]}.
        rank is the author's position among the top authors of the term as its list shows them (term_rank: by adjusted
        citations, rank_by "adjusted", else "publications") when within the first MAX_TOPIC_AUTHORS, else null;
        n_authors the number of authors of the term. kind=topic|subfield|keyword restricts the kind; year_from keeps
        terms with a publication from that year on; limit=<n> returns the first n terms only; order=rank puts the terms
        on which the author ranks best first (the topic labels of the page: kind=topic, limit=3, order=rank)."""
        if TOPICS is None or not TOPICS.has_author_layout:
            raise BadRequest("topics per author are not available on this server")
        orcid = self.parse_orcid("author")
        kind = self.pars.get("kind", "")
        if kind not in ("", "topic", "subfield", "keyword"):
            raise BadRequest("kind must be topic, subfield or keyword")
        year_from = self.parse_year("year_from")
        aid = GRAPH.lookup(orcid)
        if aid is None or aid in GRAPH.hidden:
            return [self.return_string(json.dumps({"author": {"orcid": orcid, "name": ""}, "n_total": 0, "topics": []}) + "\n")]
        limit = self.pars.get("limit", "")
        limit = min(max(int(limit), 1), MAX_AUTHOR_TOPICS) if limit.isascii() and limit.isdigit() else MAX_AUTHOR_TOPICS
        n_total, result = self.author_topic_list(aid, kind, year_from, limit, best=self.pars.get("order", "") == "rank")
        return [self.return_string(json.dumps({"author": {"orcid": GRAPH.orcid(aid), "name": GRAPH.name(aid)}, "n_total": n_total, "topics": result}) + "\n")]

    def similar_authors(self):
        """Researchers who publish on the same topics as an author, in similar proportions, and who are not co-authors:
        {"author": {"orcid", "name"}, "similar": [{"orcid", "name", "n", "aff", "cc", "aff_year", "topics": [names]}, ...]},
        the most similar first, at most SIMILAR_AUTHORS. n: publications; topics: the main shared topics (three at most)."""
        if TOPICS is None or not TOPICS.has_author_layout:
            raise BadRequest("topics per author are not available on this server")
        orcid = self.parse_orcid("author")
        aid = GRAPH.lookup(orcid)
        if aid is None or aid in GRAPH.hidden:
            return [self.return_string(json.dumps({"author": {"orcid": orcid, "name": ""}, "similar": []}) + "\n")]
        similar = []
        for b, shared in self.similar_list(aid):
            record = {"orcid": GRAPH.orcid(b), "name": GRAPH.name(b), "n": int(GRAPH.pubs(b).shape[0]), "topics": [TOPICS.terms[t]["name"] for t in shared]}
            affiliation = GRAPH.affiliation(b)
            if affiliation:
                record["aff"], record["cc"], record["aff_year"] = affiliation
            similar.append(record)
        return [self.return_string(json.dumps({"author": {"orcid": GRAPH.orcid(aid), "name": GRAPH.name(aid)}, "similar": similar}) + "\n")]

    def path(self):
        """The steps of co-authorship between two researchers (a=ORCID, b=ORCID), see degrees.py: {"a", "b": the two,
        "steps": number or null, "paths": [{"people": [...], "links": [{"n", "papers"}, ...]}, ...]}. Not for crawlers
        that name themselves: there are more pairs than anybody could read."""
        if degrees_module is None or GRAPH is None:
            raise BadRequest("paths between researchers are not available on this server")
        if crawler_name(self.environ.get("HTTP_USER_AGENT", "")):
            raise NotFound("not available for programs")
        GRAPH.refresh_exclusions()
        ids = []
        for key in ("a", "b"):
            aid = GRAPH.lookup(self.parse_orcid(key))
            if aid is None or aid in GRAPH.hidden:
                raise NotFound("no publications of this researcher in pubScan")
            ids.append(aid)
        if not path_limiter.acquire(self.ip):
            raise Busy()
        try:
            result = degrees_module.answer(GRAPH, *ids)
        finally:
            path_limiter.release(self.ip)
        note_steps(ids[0], ids[1], result["steps"])
        self.logme(f"pubscan path: {GRAPH.name(ids[0])} {GRAPH.orcid(ids[0])} - {GRAPH.name(ids[1])} {GRAPH.orcid(ids[1])} steps={result['steps']}")
        return [self.return_string(json.dumps(result) + "\n")]

    def connect_page(self):
        """The Connect page (web/connect.html) for an address that names researchers, /connect?a=<ORCID>&b=<ORCID> (the
        link of a result, which people share) or with one of the two (the link under an author's publications). The
        file is sent as it is, with these differences:
        - search engines are told not to list the address (the plain /connect may be listed; there are more pairs
          than anybody could read);
        - the fields carry the names of the researchers named (data-orcid, data-name), which the script of the page
          shows before a search has answered;
        - title, description and Open Graph tags name the researchers and, for two, the number of steps between them
          when it is known, so that the preview LinkedIn and others show for the link says what it leads to. The number
          is known when somebody has searched the pair since the last restart (the path action notes it); it is worked
          out here only for the programs that fetch link previews, and only while a search slot is free: a visitor
          does not wait for it, the script of the page searches anyway.
        An ORCID iD that names nobody in pubScan counts as not given."""
        text = connect_template()
        esc = pages_module.esc

        def put(pattern, value):
            nonlocal text
            text = re.sub(pattern, lambda m: m.group(1) + esc(value) + m.group(2), text, count=1)

        put(r'(<meta name="robots" content=")[^"]*(">)', "noindex, nofollow")
        found = {}
        if degrees_module is not None and GRAPH is not None:
            GRAPH.refresh_exclusions()
            for key in ("a", "b"):
                try:
                    aid = GRAPH.lookup(self.parse_orcid(key))
                except BadRequest:
                    continue
                if aid is not None and aid not in GRAPH.hidden and aid not in found.values():
                    found[key] = aid
        if not found:
            return [self.return_string(text)]
        names = {key: GRAPH.name(aid) or GRAPH.orcid(aid) for key, aid in found.items()}
        for key, aid in found.items():
            text = re.sub(r'(<input id="' + key + r'")', lambda m: m.group(1) + ' data-orcid="' + esc(GRAPH.orcid(aid)) + '" data-name="' + esc(names[key]) + '"', text, count=1)
        if len(found) == 1:
            (key, aid), = found.items()
            title = f"{names[key]}: degrees of separation from another researcher"
            lead = f"How many steps of co-authorship lie between {names[key]} and another researcher? Pick the second one:"
            address = f"{SITE_URL}/connect?{key}={GRAPH.orcid(aid)}"
        else:
            ids = [found["a"], found["b"]]
            known, steps = known_steps(*ids)
            if not known and PREVIEW_FETCHER.search(self.environ.get("HTTP_USER_AGENT", "")) and path_limiter.acquire(self.ip):
                try:
                    chain = degrees_module.shortest(GRAPH, ids[0], ids[1], degrees_module.MAX_PAPER_AUTHORS) or degrees_module.shortest(GRAPH, ids[0], ids[1], None)
                    known, steps = True, len(chain) - 1 if chain else None
                    note_steps(ids[0], ids[1], steps)
                finally:
                    path_limiter.release(self.ip)
            pair = f"{names['a']} and {names['b']}"
            if not known:
                title, lead = f"{pair}: degrees of separation", f"How many degrees of separation lie between {pair}?"
            elif steps is None:
                title, lead = f"{pair}: no chain of co-authors found", f"No chain of co-authors connects {pair} in pubScan."
            elif steps == 1:
                title, lead = f"{pair}: 1 degree of separation", f"{pair} are co-authors: 1 degree of separation."
            else:
                title, lead = f"{pair}: {steps} degrees of separation", f"{pair} are {steps} co-authorship steps apart."
            address = f"{SITE_URL}/connect?a={GRAPH.orcid(ids[0])}&b={GRAPH.orcid(ids[1])}"
        title += " – pubScan"
        description = lead + " pubScan shows the shortest chain of co-authors between two researchers, with the publications behind every step."
        put(r"(<title>)[^<]*(</title>)", title)
        put(r'(<meta name="description" content=")[^"]*(">)', description)
        put(r'(<meta property="og:title" content=")[^"]*(">)', title)
        put(r'(<meta property="og:description" content=")[^"]*(">)', description)
        put(r'(<meta property="og:url" content=")[^"]*(">)', address)
        return [self.return_string(text)]

    def similar_list(self, aid, limit=SIMILAR_AUTHORS):
        """[(author id, ids of the main shared topics), ...]: the authors whose topic profile is the most similar to
        that of author aid, without the hidden authors and without the co-authors of aid.
        1. Candidates: for each of the SIMILAR_TOPICS main topics of the author, the authors with about as many
           publications on it (Topics.authors_near); a candidate scores min(c, c')^2 / max(c, c') per topic, c and c'
           being the publications of the two on the topic (c for the same number, less the further they are apart).
        2. For the SIMILAR_FINALISTS best candidates all topics are read and compared with all topics of the author:
           sum of the smaller counts / sum of the larger counts (1 = the same publications per topic, 0 = no topic
           in common). So somebody is similar who works on the same mix of topics, at a similar scale.
        3. Who shares a publication with the author is left out: those are in the network already."""
        ids, counts = TOPICS.topic_profile(aid)
        if ids.shape[0] == 0:
            return []
        main = np.argsort(-counts, kind="stable")[:SIMILAR_TOPICS]
        candidates, scores = [], []
        for t, c in zip(ids[main].tolist(), counts[main].tolist()):
            b, bc = TOPICS.authors_near(t, c, SIMILAR_PER_TOPIC)
            candidates.append(b)
            scores.append(np.minimum(bc, c) ** 2 / np.maximum(bc, c))
        authors, place = np.unique(np.concatenate(candidates), return_inverse=True)
        score = np.bincount(place, weights=np.concatenate(scores), minlength=authors.shape[0])
        score[authors == aid] = 0
        mine = dict(zip(ids.tolist(), counts.tolist()))
        total = float(counts.sum())
        ranked = []
        for i in np.argsort(-score, kind="stable")[:SIMILAR_FINALISTS].tolist():
            b = int(authors[i])
            if score[i] <= 0 or b in GRAPH.hidden:
                continue
            their_ids, their_counts = TOPICS.topic_profile(b)
            theirs = dict(zip(their_ids.tolist(), their_counts.tolist()))
            shared = {t: min(c, theirs[t]) for t, c in mine.items() if t in theirs}
            smaller = float(sum(shared.values()))
            if smaller > 0:
                ranked.append((smaller / (total + float(their_counts.sum()) - smaller), b, sorted(shared, key=lambda t: -shared[t])[:3]))
        ranked.sort(key=lambda r: -r[0])
        result = []
        my_pubs = GRAPH.pubs(aid)
        for _, b, shared in ranked:
            if np.intersect1d(my_pubs, GRAPH.pubs(b)).shape[0]:      # a co-author
                continue
            result.append((b, shared))
            if len(result) == limit:
                break
        return result

    def term_rank(self, t, aid, n):
        """(place, by) of an author among the top authors of term t as the list of the term shows them
        (topic_authors_data): by "adjusted" citations among the authors with the minimum of publications, or by
        "publications" where the term has no such list or there are no citation data. The place is None when the
        author is not among the first MAX_TOPIC_AUTHORS. n: the author's publications on the term."""
        if CITATIONS is not None and CITATIONS.listed(t):
            if n < CITATIONS.min_publications:
                return None, "adjusted"
            return CITATIONS.rank(t, aid, MAX_TOPIC_AUTHORS, GRAPH.hidden, GRAPH.alone), "adjusted"
        return TOPICS.rank(t, aid, MAX_TOPIC_AUTHORS, GRAPH.hidden, GRAPH.alone), "publications"

    def author_topic_list(self, aid, kind="", year_from=None, limit=MAX_AUTHOR_TOPICS, best=False):
        """(number of terms, the first limit of them as the records of author_topics) for an author id: the terms with
        the most publications first; best: the terms on which the author ranks best first (of equal ranks the term
        with more authors), then the others by publications."""
        ids, counts, years = TOPICS.author_terms_of(aid)
        if year_from is not None:
            keep = years >= year_from
            ids, counts, years = ids[keep], counts[keep], years[keep]
        result = []
        for t, c, y in zip(ids.tolist(), counts.tolist(), years.tolist()):
            rec = TOPICS.terms[t]
            if kind and rec["kind"] != kind:
                continue
            result.append({"term": t, "name": rec["name"], "kind": rec["kind"], "subfield": rec["subfield"], "n": int(c), "year": int(y) if y > 0 else None,
                           "n_authors": int(rec["n_authors"])})
        result.sort(key=lambda r: (-r["n"], -(r["year"] or 0)))   # most publications first, newest first among equals
        n_total = len(result)
        if not best:
            result = result[:limit]
        for rec in result:   # is the author among the top authors of the term (the list topic_authors shows)?
            rec["rank"], rec["rank_by"] = self.term_rank(rec["term"], aid, rec["n"])
        if best:             # (a stable sort: the terms without a rank stay in the order by publications)
            result.sort(key=lambda r: (0, r["rank"], -r["n_authors"]) if r["rank"] else (1, 0, 0))
            result = result[:limit]
        return n_total, result

# ---- web/index.html as the server sends it (action page; the content is put together in pages.py)

SITE_URL = pages_module.SITE_URL
PAGE_FILE = os.path.join(os.path.dirname(pubscan_folder), "web", "index.html")
_page_cache = (None, None)     # (modification time and size of the file, its text cut at the slots)


CONNECT_FILE = os.path.join(os.path.dirname(pubscan_folder), "web", "connect.html")
_connect_cache = (None, "")    # (modification time and size of the file, its text)


def connect_template():
    """web/connect.html; read again when the file has changed."""
    global _connect_cache
    st = os.stat(CONNECT_FILE)
    seen = (st.st_mtime_ns, st.st_size)
    if _connect_cache[0] != seen:
        with open(CONNECT_FILE, encoding="utf-8") as f:
            _connect_cache = (seen, f.read())
    return _connect_cache[1]


def page_template():
    """web/index.html, cut at the places the server fills in; read again when the file has changed."""
    global _page_cache
    st = os.stat(PAGE_FILE)
    seen = (st.st_mtime_ns, st.st_size)
    if _page_cache[0] != seen:
        with open(PAGE_FILE, encoding="utf-8") as f:
            _page_cache = (seen, pages_module.Template(f.read()))
    return _page_cache[1]


_topic_index = None       # (the topics by field, the same as JSON): put together once, the topic table changes only with a restart


def topic_index():
    global _topic_index
    if _topic_index is None:
        data = pages_module.topic_index(TOPICS.terms)
        _topic_index = (data, json.dumps(data, separators=(",", ":")).encode("utf-8"))
    return _topic_index


def application(environ, start_response):
    return iter(TableClass(environ, start_response))
