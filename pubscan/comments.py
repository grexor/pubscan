"""The comments of visitors, shown at the bottom of the start page ("Leave us a comment").

A comment is a short text with an optional name. It is kept in a small text file next to the data
(db/comments.tab), which is only ever appended to:

    C <tab> id <tab> time <tab> who <tab> name <tab> text       a comment; who = salted hash of the browser's id
    S <tab> id <tab> time <tab> status                          its status from then on: ok, hidden or new
    # salt <salt>                                               first line

A new comment has the status "new". With MODERATED (the default) the page shows only comments with the status
"ok", so a comment appears after it was read and released; the browser that wrote it sees it at once, marked as
waiting. With MODERATED = False new comments are shown at once and only "hidden" ones are left out. The file is
read again when it changes, so a status line appended by hand or by this script takes effect without a restart.
No client address is stored. The text is kept as typed (one line, control characters removed); the page escapes it.

Releasing and hiding (the file is db/comments.tab unless another path is given first):

    python comments.py [file] list              every comment that waits, oldest first
    python comments.py [file] all               every comment with its status
    python comments.py [file] ok <id> [<id>..]  show these comments on the page
    python comments.py [file] hide <id> [..]    take them off the page
"""
import datetime
import hashlib
import os
import re
import sys
import threading
import time

MODERATED = True            # True: a comment is shown after it was released (status ok); False: at once
MAX_TEXT = 600              # characters of a comment
MIN_TEXT = 3
MAX_NAME = 40
MAX_SHOWN = 50              # comments sent to the page, newest first
PER_BROWSER_A_DAY = 3       # comments accepted from one browser, and from one address, in 24 hours
PER_ADDRESS_A_DAY = 5
PER_DAY = 200               # comments accepted from everybody in 24 hours
STATUSES = ("new", "ok", "hidden")
LINK = re.compile(r"https?://|www\.|\b[a-z0-9-]+\.(?:com|net|org|info|biz|ru|cn|xyz|top|site|online|shop|io|co|me|ly|link|click)\b", re.IGNORECASE)


class Refused(Exception):
    """A comment that is not accepted; the text of the exception is shown to the visitor."""


def one_line(text, limit):
    """The text as one line: control characters and line breaks become blanks, runs of blanks one blank."""
    text = "".join(" " if (ord(c) < 32 or 127 <= ord(c) < 160 or c in "  ​‎‏‪‫‬‭‮﻿") else c for c in str(text or ""))
    return re.sub(r" +", " ", text).strip()[:limit].strip()


class Comments():
    def __init__(self, path, moderated=MODERATED):
        self.path = path
        self.moderated = moderated
        self.lock = threading.Lock()
        self.salt = ""
        self.comments = {}           # id -> {"id", "time", "who", "name", "text", "status"}
        self.loaded = None           # (size, mtime) of the file as it was read
        self.by_address = {}         # address -> times of its comments (in memory only, for the limit)
        with self.lock:
            self.read()

    # ---- the file
    def stamp(self):
        try:
            st = os.stat(self.path)
            return (st.st_size, st.st_mtime_ns)
        except (OSError, TypeError):
            return None

    def read(self):
        """Reads the file again when it has changed (lock held)."""
        stamp = self.stamp()
        if stamp == self.loaded:
            return
        salt, comments = "", {}
        try:
            with open(self.path, encoding="utf-8") as f:
                for line in f:
                    fields = line.rstrip("\n").split("\t")
                    if line.startswith("# salt "):
                        salt = line.split()[2] if len(line.split()) == 3 else salt
                    elif fields[0] == "C" and len(fields) == 6 and fields[1].isdigit():
                        comments[int(fields[1])] = {"id": int(fields[1]), "time": fields[2], "who": fields[3], "name": fields[4], "text": fields[5], "status": "new"}
                    elif fields[0] == "S" and len(fields) == 4 and fields[1].isdigit() and fields[3] in STATUSES and int(fields[1]) in comments:
                        comments[int(fields[1])]["status"] = fields[3]
        except (OSError, TypeError, UnicodeDecodeError):
            pass
        self.salt, self.comments, self.loaded = salt or self.salt, comments, stamp

    def append(self, line):
        fd = os.open(self.path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
        try:
            os.write(fd, line.encode("utf-8"))
        finally:
            os.close(fd)

    def key(self, who):
        return hashlib.sha256((self.salt + " " + who).encode("utf-8")).hexdigest()[:24] if who and self.salt else ""

    # ---- for the page
    def shown(self, comment):
        return comment["status"] == "ok" or (not self.moderated and comment["status"] == "new")

    @staticmethod
    def public(comment, waiting=False):
        out = {"id": comment["id"], "date": comment["time"][:10], "name": comment["name"], "text": comment["text"]}
        if waiting:
            out["waiting"] = True
        return out

    def state(self, who=""):
        """What the page shows: the newest MAX_SHOWN comments that are shown, their number, and before them the
        comments of this browser that still wait (only that browser sees them)."""
        with self.lock:
            self.read()
            key = self.key(who)
            ordered = sorted(self.comments.values(), key=lambda c: c["id"], reverse=True)
            shown = [c for c in ordered if self.shown(c)]
            mine = [c for c in ordered if key and c["who"] == key and c["status"] == "new" and not self.shown(c)]
            return {"comments": [self.public(c, True) for c in mine[:PER_BROWSER_A_DAY]] + [self.public(c) for c in shown[:MAX_SHOWN]],
                    "count": len(shown), "moderated": self.moderated}

    def add(self, who, name, text, address=""):
        """Stores a comment of the browser `who` and returns the state of the page for it. Raises Refused with the
        reason when the comment is not accepted, OSError when the file cannot be written."""
        text = one_line(text, MAX_TEXT + 1)
        name = one_line(name, MAX_NAME)
        if len(text) < MIN_TEXT:
            raise Refused("the comment is empty")
        if len(text) > MAX_TEXT:
            raise Refused(f"the comment is longer than {MAX_TEXT} characters")
        if LINK.search(re.sub(r"(?i)\bpubscan\.org\b", "pubScan", text)) or LINK.search(name):   # (the name of the site itself may be written)
            raise Refused("links and web addresses are not accepted in comments")
        now = time.time()
        with self.lock:
            self.read()
            if not self.salt:
                salt = os.urandom(16).hex()
                self.append(f"# salt {salt}\n")
                self.salt = salt
            key = self.key(who)
            day_ago = f"{datetime.datetime.fromtimestamp(now - 86400):%Y-%m-%d %H:%M:%S}"
            recent = [c for c in self.comments.values() if c["time"] >= day_ago]
            if len(recent) >= PER_DAY:
                raise Refused("too many comments today, please try again tomorrow")
            if sum(c["who"] == key for c in recent) >= PER_BROWSER_A_DAY:
                raise Refused("thank you, that is enough comments for one day")
            times = [t for t in self.by_address.get(address, []) if t > now - 86400]
            if address and len(times) >= PER_ADDRESS_A_DAY:
                raise Refused("thank you, that is enough comments for one day")
            if any(c["who"] == key and c["text"] == text for c in recent):
                raise Refused("this comment was sent already")
            number = max(self.comments, default=0) + 1
            stamp = f"{datetime.datetime.fromtimestamp(now):%Y-%m-%d %H:%M:%S}"
            self.append(f"C\t{number}\t{stamp}\t{key}\t{name}\t{text}\n")
            self.comments[number] = {"id": number, "time": stamp, "who": key, "name": name, "text": text, "status": "new"}
            self.loaded = self.stamp()
            if address:
                self.by_address[address] = times + [now]
                if len(self.by_address) > 5000:
                    self.by_address = {a: t for a, t in self.by_address.items() if t and t[-1] > now - 86400}
        return number, self.state(who)

    def set_status(self, number, status):
        """Appends a status line for a comment (used by the command line below)."""
        if status not in STATUSES:
            raise ValueError(status)
        with self.lock:
            self.read()
            if number not in self.comments:
                raise KeyError(number)
            self.append(f"S\t{number}\t{datetime.datetime.now():%Y-%m-%d %H:%M:%S}\t{status}\n")
            self.comments[number]["status"] = status
            self.loaded = self.stamp()


if __name__ == "__main__":
    args = sys.argv[1:]
    path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "db", "comments.tab")
    if args and args[0] not in ("list", "all", "ok", "hide"):
        path, args = args[0], args[1:]
    command = args[0] if args else "list"
    store = Comments(path)
    if command in ("ok", "hide"):
        for value in args[1:]:
            try:
                store.set_status(int(value), "ok" if command == "ok" else "hidden")
                print(f"{value}: {'shown' if command == 'ok' else 'hidden'}")
            except (KeyError, ValueError):
                print(f"{value}: no such comment")
    else:
        rows = sorted(store.comments.values(), key=lambda c: c["id"])
        rows = rows if command == "all" else [c for c in rows if c["status"] == "new"]
        for c in rows:
            print(f"{c['id']:>5}  {c['time']}  {c['status']:<6}  {c['name'] or '(no name)'}: {c['text']}")
        print(f"{len(rows)} comment{'s' if len(rows) != 1 else ''}" + ("" if command == "all" else " waiting") + f" in {path}")
