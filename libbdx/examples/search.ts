// Search through a node on this computer: bdx-node data --limit 0 --mirror https://bdx.balc.one/net --http 6910
//   node search.ts big buck bunny          the token is in data/http.token
import { readFileSync } from "node:fs";

type File = { no: number; path: string; size: number };
type Hit = { ih: string; name: string; size: number; peers: number; time: number; files_total: number; files: File[]; magnet: string };
type Answer = { v: 1; hits: Hit[]; more: boolean; checked: number; corrected: string | null; error?: string };

const at = process.env.BDX_AT ?? "http://127.0.0.1:6910";
const token = (process.env.BDX_TOKEN ?? readFileSync("data/http.token", "utf8")).trim();

async function search(text: string, limit = 20): Promise<Answer> {
  const r = await fetch(at + "/call/search", {
    method: "POST",
    headers: { Authorization: "Bearer " + token, "Content-Type": "application/json" },
    body: JSON.stringify({ text, limit, adult: false }),
  });
  if (!r.ok) throw new Error(await r.text());
  const a = (await r.json()) as Answer;
  if (a.error) throw new Error(a.error);
  return a;
}

for (const h of (await search(process.argv.slice(2).join(" "))).hits) console.log(String(h.peers).padStart(6), h.name, h.magnet);
