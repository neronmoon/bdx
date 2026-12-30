"""Reads the bdx index (see libbdx/index/src/lib.rs) with nothing but the standard library."""
import json, os, re, struct, zlib
from itertools import accumulate

PAGE, SECTOR, SLOTS, BLOCK = 2048, 8192, 256, 1024
PIECE = 16 << 20
WHOLE, WORD_MAX, LAST = 64 << 10, 40, 0xffffffff
RULES = 2  # 2: also "word_4" for a digit that stands alone after a word

# letters with diacritics by what they fold to
_LATIN = """ss:ß a:àáâãäåāăąǎǟǡǻȁȃȧḁạảấầẩẫậắằẳẵặ ae:æ c:çćĉċčḉ e:èéêëēĕėęěȅȇȩḕḗḙḛḝẹẻẽếềểễệ i:ìíîïĩīĭįıǐȉȋḭḯỉị d:ðďđḋḍḏḑḓ n:ñńņňŋǹṅṇṉṋ o:òóôõöøōŏőơǒǫǭȍȏȫȭȯȱṍṏṑṓọỏốồổỗộớờởỡợ u:ùúûüũūŭůűųưǔǖǘǚǜȕȗṳṵṷṹṻụủứừửữự y:ýÿŷȳẏẙỳỵỷỹ th:þ g:ĝğġģǧǵḡ h:ĥħȟḣḥḧḩḫẖ j:ĵǰ k:ķǩḱḳḵ l:ĺļľłḷḹḻḽ oe:œ r:ŕŗřȑȓṙṛṝṟ s:śŝşšșṡṣṥṧṩ t:ţťŧțṫṭṯṱẗ w:ŵẁẃẅẇẉẘ z:źżžẑẓẕ b:ḃḅḇ f:ḟ m:ḿṁṃ p:ṕṗ v:ṽṿ x:ẋẍ"""
_FOLD = {ord(c): b for b, cs in (x.split(":") for x in _LATIN.split(" ")) for c in cs}
_FOLD[ord("ё")] = "е"
_CJK = "".join(f"{chr(a)}-{chr(b)}" for a, b in ((0x3040, 0x30ff), (0x3400, 0x4dbf), (0x4e00, 0x9fff), (0xac00, 0xd7af), (0xf900, 0xfaff)))
_WORD = re.compile(r"[^\W_]+")
_HAS_CJK = re.compile(f"[{_CJK}]")
_RUNS = re.compile(f"[{_CJK}]+|[^{_CJK}]+")
_KINDS = {e: k for k, es in {
    "video": "mkv mp4 avi ts m2ts wmv mov m4v mpg mpeg vob webm flv rmvb divx ogm",
    "audio": "mp3 flac m4a ogg opus wav ape wv aac dsf dff m4b wma alac aiff ac3 dts",
    "book": "pdf epub fb2 djvu mobi azw3 azw cbr cbz doc docx rtf chm",
    "app": "exe msi iso apk dmg pkg deb rpm appx ipa bin nsp xci pkgs jar",
    "image": "jpg jpeg png gif webp bmp tif tiff psd heic",
    "subs": "srt ass ssa sub idx sup vtt",
    "archive": "zip rar 7z gz tar xz bz2 zst"}.items() for e in es.split()}


def words(s, least=2):
    """least: 1 keeps single letters and digits, which the index has only as pairs()"""
    out = []
    for w in _WORD.findall(s.lower().translate(_FOLD)):
        if not _HAS_CJK.search(w):
            if len(w) >= least: out.append(w)
            continue
        for r in _RUNS.findall(w):
            if not _HAS_CJK.match(r):
                if len(r) > 1: out.append(r)
            elif len(r) <= 2: out.append(r)
            else: out += [r[i:i + 2] for i in range(len(r) - 1)]
    return out


_SEASON = re.compile("s[0-9][0-9]e[0-9]")


def keys(ws):
    """Words as they stand in the index."""
    ws = {w[:WORD_MAX] for w in ws}
    return ws | {w[:3] for w in ws if _SEASON.match(w)}


def pairs(s):
    """rocky_4 of "Rocky 4"; folders and files are apart"""
    return [f"{a[:WORD_MAX]}_{b}" for p in s.split("/") for v in [words(p, 1)] for a, b in zip(v, v[1:]) if len(b) == 1 and b in "0123456789" and len(a) > 1]


def kind(path):
    return _KINDS.get(path.rpartition(".")[2].lower()) if "." in path else None


class Query:
    """words, "a phrase", -without, kind:video, size:N"""

    def __init__(self, s):
        self.terms, self.without, self.phrases = [], [], []
        self.ways = {}  # word -> what else will do for it
        for i, part in enumerate(re.split('["“”„«»]', s)):
            if i % 2:
                ws = words(part)
                self._add(ws)
                if len(ws) > 1: self.phrases.append(ws)
                continue
            for w in part.split():
                if len(w) > 1 and w[0] == "-" and w[1].isalnum(): self.without += [x[:WORD_MAX] for x in words(w[1:])]
                elif w.startswith(("kind:", "size:")): self._add([w.lower()])
                else: self._add(words(w))

    def _add(self, ws):
        for w in ws:
            if w[:WORD_MAX] not in self.terms: self.terms.append(w[:WORD_MAX])

    def any(self, t): return [t] + self.ways.get(t, [])

    def matches(self, g):
        """Files of a group that answer. The words may stand in the torrent's name and in the path, a phrase in one of them."""
        seq = words(g["name"])
        has = keys(seq).union(pairs(g["name"]))
        if any(w in has for w in self.without): return []
        left = [t for t in self.terms if not any(x in has for x in self.any(t))]
        if not left and not self.without and not self.phrases: return g["files"]
        out = []
        for f in g["files"]:
            fseq = words(f["path"])
            fhas = keys(fseq).union(pairs(f["path"]))
            if (all(kind(f["path"]) == t[5:] if t.startswith("kind:") else str(f["size"]) == t[5:].lstrip("0") if t.startswith("size:") else any(x in fhas for x in self.any(t)) for t in left)
                    and not any(w in fhas for w in self.without)
                    and all(any(s[i:i + len(p)] == p for s in (seq, fseq) for i in range(len(s) - len(p) + 1)) for p in self.phrases)):
                out.append(f)
        return out


def _var(b, i):
    n = s = 0
    while True:
        c = b[i]
        i += 1
        n |= (c & 0x7f) << s
        if c < 0x80: return n, i
        s += 7


def _str(b, i):
    n, i = _var(b, i)
    return b[i:i + n], i + n


def group(b, i):
    if b[i]: raise ValueError("a record of an unknown kind")
    ih = b[i + 1:i + 21]
    tid, i = _var(b, i + 21)
    peers = int(2 ** ((b[i] - 1) / 4) + 0.5) if b[i] else 0
    name, i = _str(b, i + 1)
    plen, i = _var(b, i)
    whole, i = _var(b, i)
    hours, i = _var(b, i)
    total, i = _var(b, i)
    no, i = _var(b, i)
    n, i = _var(b, i)
    first, files, path = no, [], b""
    for _ in range(n):
        same = b[i]
        rest, i = _str(b, i + 1)
        path = path[:same] + rest
        size, i = _var(b, i)
        gap, i = _var(b, i)
        root = None
        if gap & 1: root = b[i:i + 32]; i += 32
        files.append({"no": no + (gap >> 1), "path": path.decode("utf-8", "replace"), "size": size, "root": root})
        no += (gap >> 1) + 1
    return {"ih": ih, "tid": tid, "name": name.decode("utf-8", "replace"), "plen": plen, "size": whole, "time": hours * 3600, "total": total, "first": first, "peers": peers, "files": files}


def split(f, at, n):
    """A read cut where the pieces of a file end: (name of the piece, place in it, length)"""
    while n:
        k = min(n, PIECE - at % PIECE)
        yield f"{f}.{at // PIECE:03}.bin", at % PIECE, k
        at += k
        n -= k


class Disk:
    def __init__(self, folder): self.folder, self.files = folder, {}

    def read(self, what):
        out = []
        for w in what:
            b = b""
            for name, at, n in split(*w):
                f = self.files.get(name)
                if not f: f = self.files[name] = open(os.path.join(self.folder, name), "rb")
                f.seek(at)
                b += f.read(n)
            out.append(b)
        return out


class List:
    def __init__(self, count, whole=None, at=0, size=0):
        self.count, self.whole, self.at, self.size, self.blocks, self.toc, self.got = count, whole, at, size, -(-count // BLOCK), [], {}

    def block(self, k, b):
        n = self.count - k * BLOCK if k + 1 == self.blocks else BLOCK
        raw = zlib.decompress(b, -15)
        d = raw[:n]
        if len(raw) > n: d = [x | y << 8 for x, y in zip(d, raw[n:])]
        if len(raw) > 2 * n: d = [x | y << 16 for x, y in zip(d, raw[2 * n:])]
        if len(raw) > 3 * n: d = [x | y << 24 for x, y in zip(d, raw[3 * n:])]
        d = list(d)
        if k: d[0] += self.toc[k - 1][0]
        return list(accumulate(d))

    def span(self, k): return (self.toc[k - 1][1] if k else 0), self.toc[k][1]


def _before(toc, x):
    lo, hi = 0, len(toc)
    while lo < hi:
        m = (lo + hi) // 2
        if toc[m][0] < x: lo = m + 1
        else: hi = m
    return lo


class Index:
    def __init__(self, files, meta, dictionary):
        m = json.loads(meta) if isinstance(meta, (str, bytes)) else meta
        if m["v"] != 1 or not 1 <= m["rules"] <= RULES or m["dict"] != zlib.crc32(dictionary): raise ValueError("an index of another version")
        self.files, self.meta, self.dict = files, m, dictionary
        self.rounds = self.reads = self.bytes = 0

    def _read(self, what):
        if not what: return []
        self.rounds += 1
        self.reads += len(what)
        self.bytes += sum(w[2] for w in what)
        got = self.files.read(what)
        if any(len(b) != w[2] for b, w in zip(got, what)): raise ValueError("a short read")
        return got

    def _unpack(self, b): return zlib.decompressobj(-15, zdict=self.dict).decompress(b)

    def _pages(self, f, n, hashes, zdict):
        """page number -> contents of its chain"""
        out = {}
        want = [(p, p) for p in sorted({h * n >> 32 for h in hashes})]
        while want:
            more = []
            for (home, _), b in zip(want, self._read([(f, p * PAGE, PAGE) for _, p in want])):
                z = b[3:3 + (b[1] | b[2] << 8)]
                out.setdefault(home, []).append(self._unpack(z) if zdict else zlib.decompress(z, -15))
                if b[0] == 1: more.append((home, int.from_bytes(b[PAGE - 4:], "little")))
            want = more
        return out

    def _lists(self, ws):
        n = self.meta["term_pages"]
        hs = [zlib.crc32(w.encode()) for w in ws]
        pages = self._pages("terms", n, hs, False)
        out = []
        for h in hs:
            got = []
            for raw in pages[h * n >> 32]:
                k, m = struct.unpack_from("<HH", raw)
                counts = raw[4 + 2 * k:4 + 3 * k]
                nums = raw[4 + 3 * k:4 + 3 * k + 4 * m]
                at = 0
                for i in range(k):
                    at += raw[4 + i] | raw[4 + k + i] << 8
                    if at > h & 0xffff: break
                    if at < h & 0xffff: continue
                    if counts[i]:
                        j = sum(counts[:i])
                        got.append(List(counts[i], [nums[x] | nums[m + x] << 8 | nums[2 * m + x] << 16 | nums[3 * m + x] << 24 for x in range(j, j + counts[i])]))
                    else:
                        cnt, lo, hi, size = struct.unpack_from("<IIBI", raw, 4 + 3 * k + 4 * m + 13 * counts[:i].count(0))
                        got.append(List(cnt, None, lo | hi << 32, size))
            out.append(got)
        return out

    def near(self, ws):
        """word -> words of the index near it: (word, groups, letters that differ)"""
        n = self.meta["hint_pages"]
        ks = {w: {zlib.crc32(x.encode()) for x in {w} | {w[:i] + w[i + 1:] for i in range(len(w))}} for w in ws if len(w) >= 4}
        pages = self._pages("hint", n, {k for v in ks.values() for k in v}, True) if ks else {}
        out = {}
        for w, v in ks.items():
            got, far = {}, 2 if len(w) >= 8 else 1
            for raw in {id(r): r for k in v for r in pages[k * n >> 32]}.values():
                i = 0
                while i < len(raw):
                    x, i = _str(raw, i)
                    c = raw[i]
                    i += 1
                    if x in got: continue
                    x = x.decode("utf-8", "replace")
                    d = osa(w, x, far)
                    if d <= far: got[x] = (x, int(2 ** ((c - 1) / 4) + 0.5) if c else 0, d)
            out[w] = list(got.values())
        return out

    def sector(self, b):
        raw = self._unpack(b[2:2 + (b[0] | b[1] << 8)])
        n = raw[0] | raw[1] << 8
        return [raw[2 + 2 * i] | raw[3 + 2 * i] << 8 for i in range(n)], raw

    def find(self, q, limit=100, budget=500, tell=None):
        """(torrents that answer, the most popular first; whether there may be more); tell is called with each as soon as it is known"""
        if isinstance(q, str): q = Query(q)
        self.rounds = self.reads = self.bytes = 0
        if not q.terms: return [], False
        # an old index has no pairs: the word alone leads to the records, and they tell
        flat = iter(self._lists([x.partition("_")[0] if self.meta["rules"] < 2 else x for t in q.terms for x in q.any(t)]))
        sets = [[l for _ in q.any(t) for l in next(flat)] for t in q.terms]
        if not all(sets): return [], False
        sets.sort(key=lambda s: sum(l.count for l in s))
        far = [l for s in sets for l in s if l.whole is None]
        for l, b in zip(far, self._read([("post", l.at, l.size if l.size <= WHOLE else max(l.blocks * 8, WHOLE)) for l in far])):
            t = l.blocks * 8 if l.blocks > 1 else 0
            l.toc = list(struct.iter_unpack("<II", b[:t])) if t else [(LAST, l.size)]
            if l.size <= WHOLE:
                l.whole = []
                for k in range(l.blocks):
                    a, z = l.span(k)
                    l.whole += l.block(k, b[t + a:t + z])
            else:
                # the start of the list came along: that is what is needed first
                for k in range(l.blocks):
                    a, z = l.span(k)
                    if t + z > len(b): break
                    l.got[k] = b[t + a:t + z]
        hits, lo, step, extra, spent, told = {}, 0, 1, 8, False, set()
        while True:
            long = [l for l in sets[0] if l.whole is None]
            hi = LAST
            if long:
                l = max(long, key=lambda l: l.count)
                i = _before(l.toc, lo) + step - 1
                if i + 1 < l.blocks: hi = l.toc[i][0]
            else:
                # a short list goes in portions too: common words cost a block for almost every candidate
                v = sorted({x for l in sets[0] for x in l.whole if x >= lo})
                if len(v) > 128 * step: hi = v[128 * step - 1]
            ready = None
            for i, s in enumerate(sets):
                got, what, who = set(), [], []
                for l in s:
                    if l.whole is not None:
                        if i == 0: got.update(x for x in l.whole if lo <= x <= hi)
                        else: got.update(l.whole)
                        continue
                    ks = range(_before(l.toc, lo), min(_before(l.toc, hi) + 1, l.blocks))
                    if i:
                        need = {min(_before(l.toc, g), l.blocks - 1) for g in ready}
                        ks = [k for k in ks if k in need]
                    for k in ks:
                        if k in l.got: got.update(x for x in l.block(k, l.got[k]) if lo <= x <= hi); continue
                        a, z = l.span(k)
                        what.append(("post", l.at + (l.blocks * 8 if l.blocks > 1 else 0) + a, z - a))
                        who.append((l, k))
                # cheaper to look into the records themselves: they are compared with the query anyway
                if i and len(what) > len(ready): continue
                for (l, k), b in zip(who, self._read(what)): got.update(x for x in l.block(k, b) if lo <= x <= hi)
                ready = got if i == 0 else ready & got
                if not ready: break
            left = sorted(ready)
            while left:
                if self.reads >= budget: spent = True; break
                n = max(limit - len(hits), 0) + extra
                if tell and not hits: n = min(n, 64)
                extra = min(extra * 2, 512)
                now, left = left[:n], left[n:]
                secs = sorted({g // SLOTS for g in now})
                data = {s: self.sector(b) for s, b in zip(secs, self._read([("rec", s * SECTOR, SECTOR) for s in secs]))}
                for g in now:
                    at, raw = data[g // SLOTS]
                    g = group(raw, at[g % SLOTS])
                    last = g
                    m = q.matches(g)
                    if m:
                        h = hits.setdefault(g["tid"], {**g, "files": []})
                        h["files"] += m
                if tell:
                    # the last one may go on in the next records
                    for t in sorted(hits)[:limit]:
                        if t not in told and t != last["tid"]: told.add(t); tell(hits[t])
                if len(hits) > limit: break
                # a torrent of thousands of files that all answer: go to the one after it
                if (left and last["first"] + len(last["files"]) < last["total"] and last["tid"] + 1 < self.meta["torrents"]
                        and last["tid"] in hits and len(hits[last["tid"]]["files"]) >= 64):
                    nxt = int.from_bytes(self._read([("tor", (last["tid"] + 1) * 4, 4)])[0], "little")
                    left = [g for g in left if g >= nxt]
            if len(hits) > limit or spent or hi == LAST: break
            lo, step = hi + 1, min(step * 4, 64)
        more = len(hits) > limit or spent
        out = [hits[t] for t in sorted(hits)][:limit]
        for h in out:
            h["files"] = h["files"][:64]
            if tell and h["tid"] not in told: tell(h)
        return out, more


# other ways to write a query: see libbdx/index/src/vary.rs
_EN = "qwertyuiop[]asdfghjkl;'zxcvbnm,.`QWERTYUIOP{}ASDFGHJKL:\"ZXCVBNM<>~"
_RU = "йцукенгшщзхъфывапролджэячсмитьбюёЙЦУКЕНГШЩЗХЪФЫВАПРОЛДЖЭЯЧСМИТЬБЮЁ"
_TO_LATIN = dict(zip("абвгдежзийклмнопрстуфхцчшщъыьэюя", "a b v g d e zh z i y k l m n o p r s t u f h ts ch sh sch  y  e yu ya".split(" ")))
_TO_CYR = [x.split("=") for x in "shch=щ sch=щ zh=ж kh=х ch=ч sh=ш ts=ц yu=ю ju=ю ya=я ja=я yo=ё iy=ий yy=ый a=а b=б c=ц d=д e=е f=ф g=г h=х i=и j=й k=к l=л m=м n=н o=о p=п r=р s=с t=т u=у v=в w=в y=ы z=з".split()]
FEW = 20


def other_layout(s):
    ru = sum(c in _RU for c in s) > sum(c.isascii() and c.isalpha() for c in s)
    t = str.maketrans(*(_RU, _EN) if ru else (_EN, _RU))
    return " ".join(w if w.startswith(("kind:", "size:")) else w.translate(t) for w in s.split(" "))


def translit(w):
    if not any(c in _TO_LATIN for c in w): return None
    t = "".join(_TO_LATIN.get(c, c) for c in w)
    return t if len(t) > 1 and t != w else None


def cyrillic(w):
    if len(w) < 4 or not re.fullmatch("[a-z]+", w): return None
    out = ""
    while w:
        a, b = next(((a, b) for a, b in _TO_CYR if w.startswith(a)), (None, None))
        if a is None: return None
        out += "й" if a == "y" and out[-1:] in tuple("аеиоуыэюя") else b
        w = w[len(a):]
    return (words(out) or [out])[0]


def _long(w): return not w.startswith(("kind:", "size:")) and len(w) >= 4 and not w.isnumeric()


def written(s):
    q = Query(s)
    held = {w[:WORD_MAX] for p in q.phrases for w in p}
    for t in q.terms:
        l = translit(t)
        if l and t not in held and not t.startswith(("kind:", "size:")): q.ways[t] = [l]
    return q


def numbered(s):
    """The same with single digits kept: "rocky 4" asks for rocky_4 or rocky4; None when there is nothing to keep"""
    q = written(s)
    kept = " / ".join(" ".join("/" if w.startswith(("-", "kind:", "size:")) else w for w in p.split()) for p in re.split('["“”„«»]', s))
    found = pairs(kept)
    for p in found:
        w, _, d = p.partition("_")
        q.terms = [t for t in q.terms if t != w]
        if p not in q.terms: q.terms.append(p)
        l = translit(w)
        q.ways[p] = [w + d] + ([f"{l}_{d}", l + d] if l else [])
    return q if found else None


def doubts(s):
    v = [x for t in Query(s).terms for x in (cyrillic(t), t) if x]
    if not re.search('["“”„«»]', s): v += Query(other_layout(s)).terms
    return list(dict.fromkeys(w for w in v if _long(w)))


def second(s, near):
    """What else could be meant; near: word -> [(word of the index, groups, letters that differ)]"""
    own = lambda w: next((n for _, n, k in near.get(w, ()) if not k), 0)
    o = other_layout(s)
    l = [w for w in Query(o).terms if _long(w)]
    if l and all(own(w) for w in l) and not any(_long(w) and own(w) for w in Query(s).terms): return written(o)
    q, found = written(s), False
    held = {w[:WORD_MAX] for p in q.phrases for w in p}
    for t in q.terms:
        if not _long(t) or t in held: continue
        n, c = own(t), cyrillic(t)
        fix = sorted((x for x in near.get(t, ()) if x[2] and (not n or x[2] == 1 and x[1] // 100 >= n)), key=lambda x: (x[2], -x[1], x[0]))
        add = [w for w in ([c] if c and own(c) else []) + [x[0] for x in fix[:1 if n else 3]] if w not in q.any(t)]
        if add: q.ways[t] = q.ways.get(t, []) + add; found = True
    return q if found else None


def osa(a, b, most):
    """Letters added, lost, replaced or swapped with the next one."""
    if abs(len(a) - len(b)) > most: return most + 1
    p2, p = None, list(range(len(b) + 1))
    for i, x in enumerate(a, 1):
        c = [i]
        for j, y in enumerate(b, 1):
            v = min(p[j] + 1, c[-1] + 1, p[j - 1] + (x != y))
            if p2 and j > 1 and x == b[j - 2] and a[i - 2] == y: v = min(v, p2[j - 2] + 1)
            c.append(v)
        if min(c) > most: return most + 1
        p2, p = p, c
    return p[-1]


def open_folder(folder, dictionary):
    with open(os.path.join(folder, "seg.json")) as f: return Index(Disk(folder), f.read(), dictionary)
