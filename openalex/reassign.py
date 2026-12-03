"""Read reassignments.tab: OpenAlex author records that carry the ORCID iD of another person.

The file (next to this script, or the one named by the environment variable REASSIGNMENTS) is described in its
own header. load() returns two tables:
  records   OpenAlex author id ("A5010825633") -> the ORCID iD the record belongs to (check digit in upper case)
  works     OpenAlex work id (digits) -> list of (wrong ORCID iD, which of its entries (1 = first), right ORCID iD)
"""
import os

PATH = os.environ.get("REASSIGNMENTS") or os.path.join(os.path.dirname(os.path.abspath(__file__)), "reassignments.tab")


def short(cell):
    """The id without the address in front of it."""
    return cell.rsplit("/", 1)[-1]


def load(path=PATH):
    records, works = {}, {}
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            for line in f:
                cells = line.split("#")[0].split()
                if len(cells) < 2:
                    continue
                first = short(cells[0])
                if first[:1] in "Aa" and first[1:].isdigit():
                    orcid = short(cells[1]).upper()
                    if len(orcid) == 19:
                        records["A" + first[1:]] = orcid
                elif first[:1] in "Ww" and first[1:].isdigit() and len(cells) >= 3:
                    wrong, _, nth = short(cells[1]).upper().partition(":")
                    right = short(cells[2]).upper()
                    if len(wrong) == 19 and len(right) == 19 and (nth.isdigit() or not nth):
                        works.setdefault(first[1:], []).append((wrong, max(int(nth or 1), 1), right))
    return records, works


def move(orcids, moves):
    """The ORCID iDs of a work (list, in author order) with the entries of `moves` put right. Returns the number
    of entries replaced. An entry that is not there (the works were extracted with the right iD) is skipped; of
    several lines for one wrong iD the later entries are found first, so the numbering of the file holds."""
    replaced = 0
    for wrong, nth, right in sorted(moves, key=lambda m: -m[1]):
        seen = 0
        for i, o in enumerate(orcids):
            if o == wrong:
                seen += 1
                if seen == nth:
                    orcids[i] = right
                    replaced += 1
                    break
    return replaced
