#!/usr/bin/env python3
"""Puts the plugin together from src/ into one file, bdx.py: that is how qBittorrent installs it.
   make.py [ADDRESS OF A COPY...]"""
import base64, os, re, sys, zlib
here = os.path.dirname(os.path.abspath(__file__))
copies = sys.argv[1:] or ["https://bdx.balc.one/net"]
src, imports = {}, {"import base64"}
for f in ("bdxindex", "h2", "ed", "mirrors", "engine"):
    s = open(os.path.join(here, "src", f + ".py"), encoding="utf-8").read()
    s = re.sub(r'^"""[\s\S]*?"""\n', "", s)
    for l in re.findall(r"^(?:import|from) .*\n", s, re.M):
        if l.startswith("import "): imports |= {"import " + x.strip() for x in l[7:].split(",")}
        else: imports.add(l.strip())
    src[f] = re.sub(r"^(?:import|from) .*\n", "", s, flags=re.M).strip("\n")
d = base64.b64encode(zlib.compress(open(os.path.join(here, "../index/dict/1.bin"), "rb").read(), 9)).decode()
d = "\n".join(d[i:i + 150] for i in range(0, len(d), 150))
out = f'''# VERSION: 0.1
# AUTHORS: the bdx authors
# LICENSING INFORMATION: MIT OR Apache-2.0
# Made by libbdx/plugin/make.py from libbdx/plugin/src: change those files instead.
"""Search over all files of public torrents in the bdx index."""
{chr(10).join(sorted(imports))}

try: from novaprinter import prettyPrinter
except ImportError: prettyPrinter = print

# copies of the index, tried in this order
COPIES = {copies!r}

'''
# ed.py has short names of its own
ed = re.sub(r"\b(P|L|D|I|BASE)\b", lambda m: "_ED_" + m[1], src["ed"])
out += "\n\n\n".join([src["bdxindex"], src["h2"], ed, src["mirrors"], src["engine"]]) + f'\n\n\nDICT = zlib.decompress(base64.b64decode("""{d}"""))\n'
open(os.path.join(here, "bdx.py"), "w", encoding="utf-8").write(out)
print(f"bdx.py: {len(out.encode()) // 1000} KB")
