"""Audio quality from file and torrent names, and grouping of search results into songs and albums.

A search result is one file; the same song shows up in many torrents (mp3 collections, FLAC albums, hi-res
remasters). Songs are grouped by a normalized title, and each song gets the best version for the chosen mode.
"""
import re

AUDIO = {"mp3", "flac", "wav", "ape", "wv", "m4a", "aac", "ogg", "oga", "opus", "alac", "aif", "aiff",
         "dsf", "dff", "wma", "mka", "tak", "mpc"}
LOSSLESS = {"flac", "wav", "ape", "wv", "alac", "aif", "aiff", "tak"}
DSD = {"dsf", "dff"}

# tiers, higher is better
HIRES, LOSSLESS_T, HIGH, MID, LOW = 5, 4, 3, 2, 1

# modes: name -> tier preference order (first tier present wins; peers break ties)
MODES = [
    ("Макс", [HIRES, LOSSLESS_T, HIGH, MID, LOW]),
    ("CD", [LOSSLESS_T, HIRES, HIGH, MID, LOW]),
    ("MP3", [HIGH, MID, LOW, LOSSLESS_T, HIRES]),
    ("Быстро", None),  # the most peers, any quality
]

_RES = re.compile(r"(?<![\d.])(16|24|32)\s*(?:-?\s*bits?|b)?\s*[-_/ ,]*\s*(44[.,]1|48|88[.,]2|96|176[.,]4|192|352[.,]8|384)(?:[.,]0)?\s*(?:k(?:hz)?)?(?![\d])", re.I)
_BITS = re.compile(r"(?<!\d)(24|32)[\s-]*bits?(?![a-z])", re.I)
_KHZ = re.compile(r"(?<![\d.])(88[.,]2|96|176[.,]4|192|352[.,]8|384)\s*k(?:hz)?(?![a-z])", re.I)
_HIRES_WORD = re.compile(r"hi[\s-]?res|hdtracks|qobuz\s*24|sacd|\bdsd", re.I)
_KBPS = re.compile(r"(?<!\d)(96|128|160|192|224|256|320)\s*(?:kbps|kbit|k\b|cbr)", re.I)
_V0 = re.compile(r"\bv0\b", re.I)

def ext_of(name):
    return name.rsplit(".", 1)[-1].lower() if "." in name else ""

def is_audio(name):
    return ext_of(name) in AUDIO

def classify(fname, tname):
    """(tier, label) of one file, e.g. (5, 'FLAC 24/96'), (3, 'MP3 320')."""
    ext = ext_of(fname); text = f"{fname} {tname}"
    if ext in DSD:
        return HIRES, "DSD"
    if ext in LOSSLESS or (ext == "m4a" and re.search(r"\balac\b", text, re.I)):
        fmt = "ALAC" if ext in ("m4a", "alac") else ext.upper().replace("AIFF", "AIFF")
        m = _RES.search(text)
        if m and m.group(1) in ("24", "32"):
            return HIRES, f"{fmt} {m.group(1)}/{m.group(2).replace(',', '.')}"
        b = _BITS.search(text); k = _KHZ.search(text)
        if b or k or _HIRES_WORD.search(text):
            return HIRES, f"{fmt} {b.group(1) if b else '24'}" + (f"/{k.group(1).replace(',', '.')}" if k else "")
        return LOSSLESS_T, fmt
    if ext in ("opus", "ogg", "oga", "m4a", "aac", "mpc"):
        fmt = {"m4a": "AAC", "oga": "OGG"}.get(ext, ext.upper())
        k = _KBPS.search(text)
        if k and int(k.group(1)) < 192:
            return MID, f"{fmt} {k.group(1)}"
        return HIGH, fmt + (f" {k.group(1)}" if k else "")
    if ext == "mp3":
        k = _KBPS.search(text)
        if k:
            kb = int(k.group(1))
            return (HIGH if kb >= 256 else MID if kb >= 160 else LOW), f"MP3 {kb}"
        if _V0.search(text):
            return HIGH, "MP3 V0"
        return MID, "MP3"
    return LOW, ext.upper()

_NUM = re.compile(r"^\s*(?:(?:cd|disc)\s*\d+\s*[-._ ]*)?[\[(]?(?:\d{1,2}[.-]\d{1,3}|\d{1,3}|[a-d]\d{1,2})[\])]?(?:\s*[-._)]\s*|\s+)(?=\D)", re.I)
_BRACKET = re.compile(r"\s*[\[(][^\])]*[\])]")
_KEEP = re.compile(r"live|cover|remix|\bmix\b|demo|acoustic|instrumental|karaoke|\bdub\b|черновик|концерт|акуст", re.I)

def split_title(fname):
    """'049. Dire Straits - Sultans Of Swing (2022 Remaster).mp3' -> ('Dire Straits', 'Sultans Of Swing')."""
    s = fname.rsplit(".", 1)[0] if "." in fname else fname
    s = _NUM.sub("", s, count=1).replace("_", " ")
    s = _BRACKET.sub(lambda m: m.group(0) if _KEEP.search(m.group(0)) else "", s).strip()
    for sep in (" - ", " – ", " — "):
        if sep in s:
            a, t = s.split(sep, 1)
            if re.fullmatch(r"\d{1,3}", a.strip()):
                return "", t.strip()
            return a.strip(), t.strip()
    m = re.match(r"^([^\d-][^-]{1,40}?)-([^-]{2,})$", s)  # 'Dire Straits-Sultans Of Swing'
    if m and " " in s:
        return m.group(1).strip(), m.group(2).strip()
    return "", s

def song_key(title):
    return re.sub(r"[^\w]+", " ", title.lower()).strip()

def artist_of(fname, tname):
    a, _ = split_title(fname)
    if a:
        return a
    m = re.match(r"^\s*(?:\[[^\]]*\]\s*)?([^\[\](]+?)\s+[-–—]\s+", tname)
    return m.group(1).strip() if m else ""

def ranked(versions, mode):
    """Versions of a song, best first for a mode index into MODES."""
    order = MODES[mode][1]
    if order is None:
        return sorted(versions, key=lambda v: (-v["peers"], -v["tier"]))
    rank = {t: i for i, t in enumerate(order)}
    return sorted(versions, key=lambda v: (rank[v["tier"]], -v["peers"], -v["size"]))

def pick(versions, mode):
    return ranked(versions, mode)[0]

def annotate(results):
    """Keep audio files only; add tier, label, artist, title to each result dict."""
    out = []
    for r in results:
        if not is_audio(r["name"]):
            continue
        tier, label = classify(r["name"], r["torrent"])
        a, t = split_title(r["name"])
        if tier == LOSSLESS_T and r["size"] > 180 << 20:  # a whole CD as one file, not a song
            t += " [образ CD]"
        out.append({**r, "tier": tier, "label": label, "artist": a or artist_of(r["name"], r["torrent"]),
                    "title": t, "key": song_key(t)})
    return out

def _n(s):
    return re.sub(r"[^\w]+", " ", s.lower()).strip()

def songs(files, mode):
    """Group annotated files by (title, artist); keep the search order of each song's first appearance.

    A file without an artist in its name joins the same-title song whose artist is in its torrent name,
    or the biggest one; covers by other artists stay separate songs."""
    by_title = {}
    for i, f in enumerate(files):
        by_title.setdefault(f["key"], []).append((i, f))
    out = []
    for key, fs in by_title.items():
        sub = {}
        for i, f in fs:
            if f["artist"] and _n(f["artist"]) in _n(f["name"]):
                sub.setdefault(_n(f["artist"]), []).append((i, f))
        for i, f in fs:
            if f["artist"] and _n(f["artist"]) in _n(f["name"]):
                continue
            tn = _n(f["torrent"])
            hit = [a for a in sub if a and a in tn]
            a = hit[0] if hit else max(sub, key=lambda a: len(sub[a])) if sub else ""
            sub.setdefault(a, []).append((i, f))
        for a, vs in sub.items():
            vs = [f for _, f in sorted(vs, key=lambda x: x[0])]
            out.append((min(i for i, _ in sub[a]), {"key": (key, a), "versions": vs, "best": pick(vs, mode)}))
    return [s for _, s in sorted(out, key=lambda x: x[0])]

def albums(files, mode):
    """Group annotated files by torrent; an album's quality is that of its tracks."""
    g = {}
    for f in files:
        g.setdefault(f["torrents"][0][0], []).append(f)
    out = []
    for ih, fs in g.items():
        tier = max(fs, key=lambda f: f["tier"])
        out.append({"ih": ih, "name": fs[0]["torrent"], "tracks": fs, "tier": tier["tier"], "label": tier["label"],
                    "peers": max(f["peers"] for f in fs), "size": sum(f["size"] for f in fs)})
    order = MODES[mode][1]
    if order is not None:  # better albums for the mode first, search order otherwise (stable sort)
        rank = {t: i for i, t in enumerate(order)}
        out.sort(key=lambda a: rank[a["tier"]] if a["tier"] in (order[0],) else 1)
    return out
