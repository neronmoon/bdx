"""bdx two-round index: tokenization, fuzzy helpers, binary encoding shared by build and client."""
import base64, hashlib, re, zlib

H_INLINE = 200      # records stored inline per term (a rare term has all of its records inline)
PRE_MAX = 8         # prefix keys are cut to this length
PRE_TOP = 16        # completions stored per prefix key
DEL_TOP = 32        # terms stored per deletion key
FUZZY_MIN = 4       # shortest word that gets typo correction

CYR = dict(zip("абвгдежзийклмнопрстуфхцчшщъыьэюя",
               ["a", "b", "v", "g", "d", "e", "zh", "z", "i", "y", "k", "l", "m", "n", "o", "p", "r", "s", "t",
                "u", "f", "h", "ts", "ch", "sh", "sch", "", "y", "", "e", "yu", "ya"]))
WORD = re.compile(r"[^\W_]+")

def norm(s):
    return s.lower().replace("ё", "е")

def translit(w):
    if not any("а" <= c <= "я" for c in w):
        return None
    t = "".join(CYR.get(c, c) for c in w)
    return t if len(t) >= 2 and t != w else None

CJK = re.compile(r"[\u3040-\u30ff\u3400-\u4dbf\u4e00-\u9fff\uac00-\ud7af\uf900-\ufaff]+")
DEL_MAX = 16        # longer words get no typo keys (hashes, glued names): they blow up the deletion index

def words(s):
    """Words of a string; CJK runs (written without spaces) become overlapping character bigrams."""
    out = []
    for w in WORD.findall(norm(s)):
        if not CJK.search(w):
            if len(w) >= 2:
                out.append(w)
            continue
        pos = 0
        for m in CJK.finditer(w):
            if m.start() - pos >= 2:
                out.append(w[pos:m.start()])
            r = m.group()
            out.extend([r] if len(r) <= 2 else [r[i:i + 2] for i in range(len(r) - 1)])
            pos = m.end()
        if len(w) - pos >= 2:
            out.append(w[pos:])
    return out

def fuzzy_ok(term):
    """Terms that get symmetric-delete keys: real words, not long hashes or digit-heavy codes."""
    return 3 <= len(term) <= DEL_MAX and sum(c.isdigit() for c in term) < 4 and not CJK.search(term)

def tokens(s):
    """Index terms of a string: words plus a latin transliteration of cyrillic words."""
    out = set()
    for w in words(s):
        out.add(w)
        t = translit(w)
        if t:
            out.add(t)
    return out

def h64(s):
    return int.from_bytes(hashlib.blake2b(s.encode("utf-8"), digest_size=8).digest(), "little")

def deletes(w):
    return {w[:i] + w[i + 1:] for i in range(len(w))}

def max_typos(n):
    """Allowed edits by word length (like Elasticsearch fuzziness AUTO, shifted by one): 1-2 -> 0, 3-4 -> 1, 5+ -> 2."""
    return 0 if n <= 2 else 1 if n <= 4 else 2

def deletes_upto(w, d):
    """The word and every string obtained by deleting up to d characters (symmetric delete keys)."""
    out = {w}; frontier = {w}
    for _ in range(d):
        frontier = {x for f in frontier for x in deletes(f) if x}
        out |= frontier
    return out

def dl1(a, b):
    """True if Damerau-Levenshtein distance(a, b) <= 1."""
    if a == b:
        return True
    la, lb = len(a), len(b)
    if abs(la - lb) > 1:
        return False
    if la == lb:
        diff = [i for i in range(la) if a[i] != b[i]]
        if len(diff) == 1:
            return True
        return len(diff) == 2 and diff[1] == diff[0] + 1 and a[diff[0]] == b[diff[1]] and a[diff[1]] == b[diff[0]]
    if la > lb:
        a, b = b, a
    i = 0
    while i < len(a) and a[i] == b[i]:
        i += 1
    return a[i:] == b[i + 1:]

VOWELS = set("aeiouyаеиоуыэюя")

def skeleton(w):
    """Consonant skeleton: first letter + consonants, repeats collapsed ('mother', 'mothr', 'mthr' -> 'mthr')."""
    out = [w[0]] if w else []
    for c in w[1:]:
        if c not in VOWELS and c != out[-1]:
            out.append(c)
    return "".join(out)

def osa(a, b, maxd=2):
    """Optimal-string-alignment (Damerau) distance, cut off above maxd."""
    if abs(len(a) - len(b)) > maxd:
        return maxd + 1
    prev2 = None; prev = list(range(len(b) + 1))
    for i in range(1, len(a) + 1):
        cur = [i] + [0] * len(b); best = i
        for j in range(1, len(b) + 1):
            v = min(prev[j] + 1, cur[j - 1] + 1, prev[j - 1] + (a[i - 1] != b[j - 1]))
            if i > 1 and j > 1 and a[i - 1] == b[j - 2] and a[i - 2] == b[j - 1]:
                v = min(v, prev2[j - 2] + 1)
            cur[j] = v; best = min(best, v)
        if best > maxd:
            return maxd + 1
        prev2, prev = prev, cur
    return prev[-1]

def varint(n, out):
    while n >= 0x80:
        out.append((n & 0x7F) | 0x80); n >>= 7
    out.append(n)

def rvarint(b, i):
    n = s = 0
    while True:
        c = b[i]; i += 1; n |= (c & 0x7F) << s
        if c < 0x80:
            return n, i
        s += 7

def put_str(s, out, cap=300):
    b = s.encode("utf-8")[:cap]; varint(len(b), out); out += b

def get_str(b, i):
    n, i = rvarint(b, i)
    return b[i:i + n].decode("utf-8", "replace"), i + n

# --- records: one file group (same name + size) -------------------------------------------
def enc_rec(score, size, refs, fname, tname):
    b = bytearray(); varint(score, b); varint(size, b); varint(len(refs), b)
    for tid, fi in refs:
        varint(tid, b); varint(fi, b)
    put_str(fname, b); put_str(tname, b, 200)
    return bytes(b)

def iter_recs(b, partial=False):
    """Records of a blob; partial=True stops quietly at a record cut by a truncated read."""
    if partial:
        try:
            yield from iter_recs(b)
        except (IndexError, UnicodeDecodeError):
            return
        return
    i = 0
    while i < len(b):
        score, i = rvarint(b, i); size, i = rvarint(b, i); n, i = rvarint(b, i); refs = []
        for _ in range(n):
            tid, i = rvarint(b, i); fi, i = rvarint(b, i); refs.append((tid, fi))
        fname, i = get_str(b, i); tname, i = get_str(b, i)
        yield score, size, refs, fname, tname

# Codec is chosen by the dictionary: a zstd dictionary (magic 37 A4 30 EC) means zstd, anything else zlib.
try:
    import zstandard as _zs
except ImportError:
    _zs = None
_ZC = {}
_ZTL = __import__("threading").local()  # zstd decompressors are not thread-safe: one set per thread

def is_zstd(zdict):
    return bool(zdict) and zdict[:4] == b"\x37\xa4\x30\xec"

def zc(data, zdict, level=6):
    if is_zstd(zdict):
        c = _ZC.get((zdict, level))
        if c is None:
            c = _ZC[(zdict, level)] = _zs.ZstdCompressor(level=level, dict_data=_zs.ZstdCompressionDict(zdict))
        return c.compress(data)
    c = zlib.compressobj(level, zdict=zdict) if zdict else zlib.compressobj(level)
    return c.compress(data) + c.flush()

def zd(data, zdict, partial=False):
    """partial=True: data is the head of a stream (a truncated range read); return what it decodes to."""
    if is_zstd(zdict):
        zds = _ZTL.__dict__.setdefault("d", {}); d = zds.get(zdict)
        if d is None:
            d = zds[zdict] = _zs.ZstdDecompressor(dict_data=_zs.ZstdCompressionDict(zdict))
        return d.decompressobj().decompress(data) if partial else d.decompress(data)
    d = zlib.decompressobj(zdict=zdict) if zdict else zlib.decompressobj()
    out = d.decompress(data)
    return out if partial else out + d.flush()

def train_dict(samples, size):
    return _zs.train_dictionary(size, samples).as_bytes()

# --- main bucket entry: term -> df + inline records (+ pointer to deep records) -------------
def enc_main(term, df, nin, ndeep, dfile, doff, dlen, blob):
    b = bytearray(); put_str(term, b)
    for v in (df, nin, ndeep, dfile, doff, dlen, len(blob)):
        varint(v, b)
    return bytes(b) + blob

class Entry:
    __slots__ = ("term", "df", "nin", "ndeep", "dfile", "doff", "dlen", "blob")

def parse_main(b, want):
    out = {}; i = 0
    while i < len(b):
        term, i = get_str(b, i); vals = []
        for _ in range(7):
            v, i = rvarint(b, i); vals.append(v)
        if term in want:
            e = Entry(); e.term = term
            e.df, e.nin, e.ndeep, e.dfile, e.doff, e.dlen, bl = vals
            e.blob = b[i:i + bl]; out[term] = e
        i += vals[6]
    return out

# --- aux bucket entry: key -> [(term, df)] (deletion index and prefix index) -----------------
def enc_aux(key, items):
    """items: (term, df, deep file, deep offset, deep length) - the deep pointer lets round 2 read it directly."""
    b = bytearray(); put_str(key, b); varint(len(items), b)
    for t, *vals in items:
        put_str(t, b)
        for v in vals:
            varint(v, b)
    return bytes(b)

def parse_aux(b, want):
    out = {}; i = 0
    while i < len(b):
        key, i = get_str(b, i); n, i = rvarint(b, i); items = []
        for _ in range(n):
            t, i = get_str(b, i); vals = [t]
            for _ in range(4):
                v, i = rvarint(b, i); vals.append(v)
            items.append(tuple(vals))
        if key in want:
            out[key] = items
    return out

def pack_sizes(sizes):
    b = bytearray()
    for s in sizes:
        varint(s, b)
    return base64.b64encode(zlib.compress(bytes(b), 9)).decode()

def unpack_sizes(s, n):
    b = zlib.decompress(base64.b64decode(s)); out = []; i = 0
    for _ in range(n):
        v, i = rvarint(b, i); out.append(v)
    return out
