// bdx ingest: takes metadata batches from any crawler (POST /push, a gzipped file of JSON lines {info: base64 info
// dict, via, np, pa, t}) and stores them as they are in R2 under INCOMING for the collector. All checking happens in the
// collector: it computes each infohash itself (sha1 of the info dict, never the sender's word) and parses the dict, so
// nobody can attach a name or files to someone else's torrent. Here only what costs no CPU (the free plan gives a Worker
// ~10 ms): a per-IP rate limit, a size limit and the gzip magic. The sender's IP goes into the key as a salted hash,
// so the collector can count bad records per sender.
const MAX_BODY = 16 << 20;
const json = (o, status = 200) => new Response(JSON.stringify(o), { status, headers: { "content-type": "application/json" } });
const hex = (b) => [...new Uint8Array(b)].map((x) => x.toString(16).padStart(2, "0")).join("");

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    if (req.method === "GET" && url.pathname === "/") return new Response("bdx ingest: POST /push with a gzipped file of JSON lines\n");
    if (req.method !== "POST" || url.pathname !== "/push") return json({ error: "not found" }, 404);
    const ip = req.headers.get("cf-connecting-ip") || "";
    const { success } = await env.LIMIT.limit({ key: ip });
    if (!success) return json({ error: "rate limit" }, 429);
    const body = new Uint8Array(await req.arrayBuffer());
    if (body.length < 18 || body.length > MAX_BODY) return json({ error: "body empty or too large" }, 413);
    if (body[0] !== 0x1f || body[1] !== 0x8b) return json({ error: "not gzip" }, 400);
    const by = hex(await crypto.subtle.digest("SHA-256", new TextEncoder().encode(env.SALT + ip))).slice(0, 16);
    const day = new Date().toISOString().slice(0, 10).replaceAll("-", "");
    const key = `${env.INCOMING}${day}/${Date.now()}-${by}-${Math.random().toString(36).slice(2, 8)}.jsonl.gz`;
    await env.BUCKET.put(key, body, { httpMetadata: { contentType: "application/gzip" } });
    return json({ stored: body.length });
  },
};
