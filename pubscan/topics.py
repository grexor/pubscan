"""Author-topic table built by openalex/db_topics.py: who publishes on which OpenAlex topic or keyword.

The per-term author lists are memory-mapped numpy arrays (shared between processes, paged in on first
use); the term vocabulary (a few MB of JSON) is held in memory with a word-prefix index for the
autocomplete. Author ids are positions in the graph's ORCID table, so names come from graph.py.

Two formats of the arrays are read (meta.json, "format"): 2 as db_topics.py writes them (int32 ids, uint16
counts, int16 years: 8 bytes a pair) and 3 as openalex/db_topics_pack.py packs them (5 bytes a pair: ids in 3
bytes, counts and years in one byte each, see there). The methods answer with plain ids (int32), counts (int32)
and years (int16, 0 = unknown) whatever the format; only the pairs asked for are unpacked.
"""
import os
import re
import json
import bisect
import numpy as np
from unidecode import unidecode

WORD_RE = re.compile(r"[a-z0-9]+")
KIND_RANK = {"topic": 0, "subfield": 1, "keyword": 2}


def words(text):
    return WORD_RE.findall(unidecode(text or "").lower())


def mapped(path):
    """The array of a .npy file, memory-mapped read-only. It is handed out as a plain array over the mapping: a piece
    of it is then cut some ten times faster than a piece of numpy's memmap object, and pieces are cut all the time."""
    return np.asarray(np.load(path, mmap_mode="r"))


class Topics:

    FILES = ("term_off", "term_authors", "term_counts", "term_years")
    AUTHOR_FILES = ("author_off", "author_terms", "author_counts", "author_years")   # the same pairs by author (optional)
    # format 4 (db_topics_pack.py, "runs"): the counts of a term, and the counts and years of an author, stand as runs
    # of equal values instead of a value per pair. A term's authors are sorted by count, an author's terms by count
    # and year, so there are few runs:
    #   term_run_pos.npy  int64   where each run of equal counts begins in term_authors (a run ends with its term);
    #                             one more entry at the end: the number of pairs
    #   term_run_val.npy  uint8   the count of the run, as term_counts stored it (255 = 255 or more)
    #   author_run_off.npy uint32 runs of author a = author_runs[off[a]:off[a+1]]
    #   author_runs.npy   {"count": uint8, "year": uint8, "len": uint8}   as author_counts and author_years stored
    #                             them, for `len` terms in a row
    FILES_RUNS = ("term_off", "term_authors", "term_run_pos", "term_run_val", "term_years")
    AUTHOR_FILES_RUNS = ("author_off", "author_terms", "author_run_off", "author_runs")

    def __init__(self, folder):
        self.folder = folder
        self.meta = json.load(open(os.path.join(folder, "meta.json")))
        self.format = int(self.meta.get("format") or 2)
        if self.format not in (2, 3, 4):
            raise ValueError(f"{folder}: topic files of format {self.format}, this server reads formats 2, 3 and 4")
        self.packed = self.format >= 3
        self.runs = self.format == 4
        for name in (self.FILES_RUNS if self.runs else self.FILES):
            setattr(self, name, mapped(os.path.join(folder, name + ".npy")))
        if self.runs:                                                  # per term: the first of its runs of equal counts
            self.term_run_first = np.searchsorted(self.term_run_pos, self.term_off)
        self.year_base = int(self.meta.get("year_base") or 0)         # format 3: stored year = year - year_base
        author_files = self.AUTHOR_FILES_RUNS if self.runs else self.AUTHOR_FILES
        self.has_author_layout = all(os.path.isfile(os.path.join(folder, name + ".npy")) for name in author_files)
        if self.has_author_layout:
            for name in author_files:
                setattr(self, name, mapped(os.path.join(folder, name + ".npy")))
        self._is_topic = None                                          # per term: is it a topic (see topic_profile)
        self._places = {}                                              # (term, author) -> place on the term's list (see _place)
        self.over = {}                                                 # format 3: counts of 255 or more, by array name
        if self.packed:
            for name in ("term_counts", "author_counts"):
                if os.path.isfile(os.path.join(folder, name + "_over.npy")):
                    self.over[name] = (np.load(os.path.join(folder, name + "_over_pos.npy")), np.load(os.path.join(folder, name + "_over.npy")))
        self.terms = json.load(open(os.path.join(folder, "terms.json"), encoding="utf-8"))
        self.n_terms = len(self.terms)
        # word -> term ids, and the sorted word list for prefix ranges
        index = {}
        self.term_words = []
        for t, rec in enumerate(self.terms):
            ws = words(rec["name"])
            self.term_words.append(ws)
            for w in set(ws):
                index.setdefault(w, []).append(t)
        self.word_terms = {w: np.array(ts, dtype=np.int32) for w, ts in index.items()}
        self.word_list = sorted(self.word_terms)
        self.exact = {}
        for t, ws in enumerate(self.term_words):
            self.exact.setdefault(" ".join(ws), []).append(t)

    # ---- vocabulary
    def terms_with_prefix(self, token):
        """Ids of the terms with a word starting with token (token itself is a full word or a prefix)."""
        lo = bisect.bisect_left(self.word_list, token)
        hi = bisect.bisect_right(self.word_list, token + "￿")
        if lo == hi:
            return np.zeros(0, dtype=np.int32)
        return np.unique(np.concatenate([self.word_terms[w] for w in self.word_list[lo:hi]]))

    def suggest(self, text, limit=20, max_tokens=8):
        """Terms whose name contains every typed token as a word prefix, best first: exact names, then
        by number of publications (topics before keywords when equal)."""
        return self.search(text, limit, max_tokens)[1]

    def search(self, text, limit=20, max_tokens=8):
        """(number of terms matching the text, the best limit of them): the terms of suggest(), with their number."""
        tokens = words(text)[:max_tokens]
        if not tokens:
            return 0, []
        hits = None
        for token in tokens:
            ids = self.terms_with_prefix(token)
            hits = ids if hits is None else np.intersect1d(hits, ids, assume_unique=True)
            if hits.shape[0] == 0:
                return 0, []
        typed = " ".join(tokens)
        exact = set(self.exact.get(typed, ()))

        def rank(t):
            rec = self.terms[t]
            return (0 if t in exact else 1, -rec["n_pubs"], KIND_RANK.get(rec["kind"], 9))
        found = [t for t in hits.tolist() if self.terms[t]["n_authors"] > 0]
        return len(found), [dict(self.term_record(t), exact=t in exact) for t in sorted(found, key=rank)[:limit]]

    def named(self, text):
        """The term whose name is the text, compared as words (case and punctuation do not count), or None: of
        several terms with these words the one suggest() puts first. Unlike suggest() it takes the whole text,
        however many words it has, and nothing but an exact name: it tells whether an address names a term."""
        typed = words(text)
        ids = [t for t in self.exact.get(" ".join(typed), ()) if self.terms[t]["n_authors"] > 0] if typed else []
        if not ids:
            return None
        best = min(ids, key=lambda t: (-self.terms[t]["n_pubs"], KIND_RANK.get(self.terms[t]["kind"], 9)))
        return dict(self.term_record(best), exact=True)

    def named_kinds(self, text):
        """The kinds ("topic", "subfield", "keyword") of all the terms whose name is the text, compared as named()
        compares: terms named alike share one address (/topic/<name>), which shows the term that named() gives."""
        return {self.terms[t]["kind"] for t in self.exact.get(" ".join(words(text)), ()) if self.terms[t]["n_authors"] > 0}

    def term_record(self, t):
        rec = self.terms[t]
        return {"term": t, "name": rec["name"], "kind": rec["kind"], "subfield": rec["subfield"], "field": rec["field"],
                "n_authors": rec["n_authors"], "n_pubs": rec["n_pubs"]}

    # ---- reading the arrays (both formats)
    def _ids(self, stored):
        """Plain ids (int32) of a piece of term_authors / author_terms."""
        if not self.packed:
            return stored
        ids = stored["lo"].astype(np.int32)
        ids |= stored["hi"].astype(np.int32) << 16
        return ids

    def _counts(self, name, stored, positions):
        """Counts (int32) of a piece of the array `name`; positions: where the piece sits in the array (a start, or an
        array of positions), needed for the counts of 255 or more of format 3."""
        if not self.packed:
            return stored
        counts = stored.astype(np.int32)
        over_pos, over = self.over[name]
        if np.isscalar(positions):
            a, b = np.searchsorted(over_pos, (positions, positions + counts.shape[0]))
            if b > a:
                counts[over_pos[a:b] - positions] = over[a:b]
        else:
            big = np.flatnonzero(counts == 255)
            if big.size:
                counts[big] = over[np.searchsorted(over_pos, positions[big])]
        return counts

    def _term_runs(self, lo, hi):
        """(first run, run after the last) of the runs of equal counts that hold the pairs lo..hi-1 of term_authors."""
        return int(np.searchsorted(self.term_run_pos, lo, "right")) - 1, int(np.searchsorted(self.term_run_pos, hi, "left"))

    def _term_counts(self, lo, hi):
        """Counts (int32) of the pairs lo..hi-1 of term_authors."""
        if not self.runs:
            return self._counts("term_counts", self.term_counts[lo:hi], lo)
        if hi <= lo:
            return np.zeros(0, dtype=np.int32)
        r0, r1 = self._term_runs(lo, hi)
        lengths = np.diff(np.clip(self.term_run_pos[r0:r1 + 1], lo, hi))
        return self._counts("term_counts", np.repeat(self.term_run_val[r0:r1], lengths), lo)

    def _term_counts_at(self, at):
        """Counts (int32) of the pairs at the positions `at` (ascending array) of term_authors."""
        if not self.runs:
            return self._counts("term_counts", self.term_counts[at], at)
        return self._counts("term_counts", self.term_run_val[np.searchsorted(self.term_run_pos, at, "right") - 1], at)

    def _years(self, stored):
        """Years (int16, 0 = unknown) of a piece of term_years / author_years."""
        if not self.packed:
            return stored
        years = stored.astype(np.int16)
        years[years > 0] += self.year_base
        return years

    def _from_year(self, stored, year_from):
        """Mask of the stored years that are year_from or later."""
        if not self.packed:
            return stored >= year_from
        threshold = max(year_from - self.year_base, 1)
        if threshold > 255:
            return np.zeros(stored.shape[0], dtype=bool)
        return stored >= np.uint8(threshold)

    # ---- authors of a term
    def valid_term(self, t):
        return 0 <= t < self.n_terms

    def authors(self, t, limit=None):
        """(author ids, publication counts, newest years) of term t, strongest author first; with a limit the first
        limit of them only."""
        lo, hi = int(self.term_off[t]), int(self.term_off[t + 1])
        if limit is not None:
            hi = min(hi, lo + limit)
        return self._ids(self.term_authors[lo:hi]), self._term_counts(lo, hi), self._years(self.term_years[lo:hi])

    def top_authors(self, t, n, year_from=None, hidden=(), leave_out=None, places_out=None):
        """(number of authors, ids, counts, newest years of the first n of them) of term t, strongest first, as lists;
        year_from keeps the authors with a publication from that year on, hidden (author ids) are left out, and so are
        the authors for whom leave_out(id) is true: the next ones of the list take their places. leave_out is asked for
        the authors read only, so the number of authors is without them only when the whole list has been read. Only
        the years are read for the whole term, and only with a year_from: the rest is read for the n authors.
        places_out: a list that receives the places (0 = first) of the authors on the whole list of the term."""
        lo, hi = int(self.term_off[t]), int(self.term_off[t + 1])
        keep = self._from_year(self.term_years[lo:hi], year_from) if year_from is not None else None
        kept = None if keep is None else np.flatnonzero(keep)
        length = hi - lo if keep is None else int(kept.shape[0])
        drop = []                              # places of the hidden authors on the list (in most terms: none)
        for a in hidden:
            place = self._place(t, a, lo, hi)
            if place is not None and (keep is None or keep[place]):
                drop.append(place)
        out, left_out, start, take = [], 0, 0, n + len(drop)
        while start < length and len(out) < n:
            end = min(start + take, length)
            if keep is None:
                places = np.arange(start, end)
                a, b = lo + start, lo + end
                ids, counts, years = self._ids(self.term_authors[a:b]), self._term_counts(a, b), self._years(self.term_years[a:b])
            else:
                places = kept[start:end]
                at = places + lo
                ids, counts, years = self._ids(self.term_authors[at]), self._term_counts_at(at), self._years(self.term_years[at])
            if drop:
                shown = ~np.isin(places, drop)
                ids, counts, years, places = ids[shown], counts[shown], years[shown], places[shown]
            for row in zip(ids.tolist(), counts.tolist(), years.tolist(), places.tolist()):
                if len(out) == n:
                    break
                if leave_out is not None and leave_out(row[0]):
                    left_out += 1
                else:
                    out.append(row)
            start = end
        total = length - len(drop) - (left_out if len(out) < n else 0)
        if places_out is not None:
            places_out.extend(r[3] for r in out)
        return total, [r[0] for r in out], [r[1] for r in out], [r[2] for r in out]

    def _place(self, t, a, lo, hi):
        """Place (0 = first) of author a on the whole list of term t, or None. Looked up once per pair and kept: it is
        asked for the hidden authors only, with every request for one of their terms."""
        place = self._places.get((t, a), -1)
        if place == -1:
            place = None
            if not self.has_author_layout or t in self.author_terms_of(a)[0]:    # the layout by author holds every pair of the layout by term
                where = np.flatnonzero(self._ids(self.term_authors[lo:hi]) == a)
                place = int(where[0]) if where.size else None
            if len(self._places) > 100_000:
                self._places.clear()
            self._places[(t, a)] = place
        return place

    def rank(self, t, a, within, hidden=(), leave_out=None):
        """Place (1 = first) of author a among the first `within` authors of term t, or None; counted as top_authors
        lists them, without the hidden authors and those for whom leave_out(id) is true. (Three times as many
        authors are looked through: more than two of three are never left out.)"""
        lo = int(self.term_off[t])
        hi = min(lo + (3 * within if hidden or leave_out else within), int(self.term_off[t + 1]))
        ids = self._ids(self.term_authors[lo:hi])
        hit = np.flatnonzero(ids == a)
        if not hit.size or a in hidden or (leave_out is not None and leave_out(a)):
            return None
        place = 1
        for b in ids[:int(hit[0])].tolist():
            if b not in hidden and not (leave_out is not None and leave_out(b)):
                place += 1
                if place > within:
                    return None
        return place

    def _first_below(self, stored, lo, hi, value):
        """First place in [lo, hi) of a piece that is sorted from the largest value down whose value is below `value`
        (hi when there is none); a few single values are read, not the piece."""
        while lo < hi:
            mid = (lo + hi) // 2
            if int(stored[mid]) < value:
                hi = mid
            else:
                lo = mid + 1
        return lo

    def authors_near(self, t, count, limit):
        """(author ids, publication counts) of the authors of term t who have about `count` publications on it:
        between a quarter of it and four times as many. Of more than `limit` such authors, the `limit` around those
        with exactly `count` are returned. The list of a term is sorted by count, so only that part of it is read."""
        lo, hi = int(self.term_off[t]), int(self.term_off[t + 1])
        top = 255 if self.packed else 1 << 30          # format 3 stores 255 for every count of 255 or more
        if self.runs:                                  # the runs of the term: their counts and where they begin
            r0, r1 = int(self.term_run_first[t]), int(self.term_run_first[t + 1])
            values, begins = self.term_run_val[r0:r1], self.term_run_pos[r0:r1 + 1]

            def below(a, b, value):
                return min(b, max(a, int(begins[np.count_nonzero(values >= value)])))
        else:
            stored = self.term_counts

            def below(a, b, value):
                return self._first_below(stored, a, b, value)
        start = lo if 4 * count >= top else below(lo, hi, 4 * count + 1)
        end = below(start, hi, min(max(1, (count + 3) // 4), top))
        if end - start > limit:
            a = below(start, end, min(count + 1, top))
            b = below(a, end, min(count, top))
            start = max(start, min((a + b) // 2 - limit // 2, end - limit))
            end = start + limit
        return self._ids(self.term_authors[start:end]), self._term_counts(start, end)

    # ---- terms of an author
    def topic_profile(self, a):
        """(term ids, publication counts) of the topics of author a (kind "topic": without subfields and keywords)."""
        if self._is_topic is None:
            self._is_topic = np.array([rec["kind"] == "topic" for rec in self.terms], dtype=bool)
        ids, counts, _ = self.author_terms_of(a)
        keep = self._is_topic[ids]
        return ids[keep], counts[keep]

    def author_terms_of(self, a):
        """(term ids, publication counts, newest years) of author a, strongest term first;
        empty when the author layout was not built."""
        if not self.has_author_layout or not (0 <= a < self.author_off.shape[0] - 1):
            empty = np.zeros(0, dtype=np.int32)
            return empty, empty, empty.astype(np.int16)
        lo, hi = int(self.author_off[a]), int(self.author_off[a + 1])
        if self.runs:
            runs = self.author_runs[int(self.author_run_off[a]):int(self.author_run_off[a + 1])]
            lengths = runs["len"]
            return (self._ids(self.author_terms[lo:hi]), self._counts("author_counts", np.repeat(runs["count"], lengths), lo),
                    self._years(np.repeat(runs["year"], lengths)))
        return self._ids(self.author_terms[lo:hi]), self._counts("author_counts", self.author_counts[lo:hi], lo), self._years(self.author_years[lo:hi])


def load(folder):
    """Topics for the folder, or None when the files are not there (topic search is then unavailable)."""
    if not folder or not os.path.isfile(os.path.join(folder, "meta.json")):
        return None
    return Topics(folder)
