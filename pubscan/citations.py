"""Citations of the publications, and of the authors on a topic (files built by openalex/db_citations.py and packed by
openalex/db_citations_pack.py; memory-mapped, folder db/citations). Optional: without the folder the pages show no
citations.

  pub_cites.npy            uint8[M]     citations of every publication of the graph; 255 = 255 or more, the number is then in
  pub_cites_over.npy       uint32       ... this array, at the place of the publication in
  pub_cites_over_pos.npy   int32        ... this sorted list of publications
  term_cites.npy           uint32[R]    citations of the publications behind every (term, author) pair, in the order of
                                        term_authors of the topic table (all publications the ranking counts)
  term_cites_weighted.npy  float32[R]   their adjusted citations (see cited_weighted), in the same order
  cited_off.npy            int64[T+1]   the most cited authors of term t (at most 1,000, of those with at least
                                        meta["min_publications"] publications on the term) = off[t]:off[t+1] of
  cited_place.npy          int32        ... their places on the list of the term,
  cited_total.npy          uint32       ... their citations
  cited_plain_*.npy                     the same four for the order by citations (not weighted)
  cited_weighted.npy       float32      ... and their weighted citations, by which they are ordered, from the largest
                                        down. Weighted by the number of authors of a publication: up to 10 authors it
                                        counts with all its citations, with n > 10 authors with citations * 10 / n
The three pub_cites files are read into memory (140 MB: a publication list asks for 300 scattered publications); the
others are memory-mapped, and a topic list reads one short piece of term_cites, or of the three cited_ files.
"""
import json
import os

import numpy as np

IN_MEMORY = ("pub_cites", "pub_cites_over", "pub_cites_over_pos")
FILES = ("term_cites", "term_cites_weighted", "cited_off", "cited_place", "cited_total", "cited_weighted",
         "cited_plain_off", "cited_plain_place", "cited_plain_total", "cited_plain_weighted")


class Citations:

    def __init__(self, folder, graph, topics):
        self.meta = json.load(open(os.path.join(folder, "meta.json")))
        for name in IN_MEMORY:
            setattr(self, name, np.load(os.path.join(folder, name + ".npy")))
        for name in FILES:
            setattr(self, name, np.asarray(np.load(os.path.join(folder, name + ".npy"), mmap_mode="r")))
        if self.pub_cites.shape[0] != graph.n_pubs or self.meta.get("topics_built") != topics.meta.get("built") \
                or self.term_cites.shape[0] != topics.term_authors.shape[0] or self.term_cites_weighted.shape[0] != self.term_cites.shape[0]:
            raise ValueError(f"{folder}: the citations were not built for this graph and topic table")
        self.topics = topics
        self.min_publications = int(self.meta.get("min_publications", 1))
        # the years whose publications the weighted citations count (first, last), found at the build; None: all years
        self.window = (int(self.meta["window_from"]), int(self.meta["newest_year"])) if "window_from" in self.meta else None

    def of_publication(self, p):
        n = int(self.pub_cites[p])
        return n if n < 255 else int(self.pub_cites_over[np.searchsorted(self.pub_cites_over_pos, p)])

    def of_publications(self, pubs):
        """Citations (int64 array) of the publications `pubs` (array of their numbers)."""
        pubs = np.asarray(pubs, dtype=np.int64)
        n = self.pub_cites[pubs].astype(np.int64)
        over = np.flatnonzero(n == 255)
        n[over] = self.pub_cites_over[np.searchsorted(self.pub_cites_over_pos, pubs[over])]
        return n

    def of_places(self, t, places):
        """(citations, adjusted citations) of the authors at these places of the list of term t, as two lists."""
        at = np.asarray(places, dtype=np.int64) + int(self.topics.term_off[t])
        return self.term_cites[at].tolist(), self.term_cites_weighted[at].tolist()

    def top_authors(self, t, n, year_from=None, hidden=(), leave_out=None, plain=False):
        """The n authors of term t with the most weighted citations (plain: with the most citations), of those with
        min_publications or more on it: [(id, publications, newest year, citations, weighted citations), ...]. The
        arguments are those of Topics.top_authors; with a year_from the authors are taken from the 1,000 most cited
        ones, so there can be fewer than n."""
        cited_off, cited_place, cited_total, cited_weighted = (
            (self.cited_plain_off, self.cited_plain_place, self.cited_plain_total, self.cited_plain_weighted) if plain
            else (self.cited_off, self.cited_place, self.cited_total, self.cited_weighted))
        lo, hi = int(cited_off[t]), int(cited_off[t + 1])
        places = cited_place[lo:hi].astype(np.int64)
        at = places + int(self.topics.term_off[t])
        ids, years = self.topics._ids(self.topics.term_authors[at]), self.topics._years(self.topics.term_years[at])
        chosen = []
        for i, (a, year) in enumerate(zip(ids.tolist(), years.tolist())):
            if len(chosen) == n:
                break
            if (year_from is None or year >= year_from) and a not in hidden and not (leave_out is not None and leave_out(a)):
                chosen.append(i)
        if not chosen:
            return []
        order = np.argsort(at[chosen])                       # _term_counts_at wants ascending positions
        counts = np.empty(len(chosen), dtype=np.int64)
        counts[order] = self.topics._term_counts_at(at[chosen][order])
        return [(int(ids[i]), int(c), int(years[i]), int(cited_total[lo + i]), float(cited_weighted[lo + i])) for i, c in zip(chosen, counts.tolist())]

    def listed(self, t):
        """Whether term t has a list by citations: some author with min_publications on it is cited."""
        return int(self.cited_off[t + 1]) > int(self.cited_off[t])

    def rank(self, t, a, within, hidden=(), leave_out=None):
        """Place (1 = first) of author a among the first `within` authors of term t by weighted citations, or None;
        counted as top_authors lists them, without the hidden authors and those for whom leave_out(id) is true.
        (Three times as many authors are looked through: more than two of three are never left out.)"""
        lo = int(self.cited_off[t])
        hi = min(lo + (3 * within if hidden or leave_out else within), int(self.cited_off[t + 1]))
        if hi <= lo:
            return None
        at = self.cited_place[lo:hi].astype(np.int64) + int(self.topics.term_off[t])
        ids = self.topics._ids(self.topics.term_authors[at])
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


def load(folder, graph, topics):
    """Citations for the folder, or None when the files are not there."""
    if not folder or graph is None or topics is None or not os.path.isfile(os.path.join(folder, "meta.json")):
        return None
    return Citations(folder, graph, topics)
