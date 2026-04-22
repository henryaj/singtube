import express from "express";
import { fileURLToPath } from "url";
import { dirname, join } from "path";
import { spawn } from "child_process";
import Database from "better-sqlite3";

const __dirname = dirname(fileURLToPath(import.meta.url));
const app = express();
app.use(express.json());

const db = new Database(join(__dirname, "singtube.db"));
// WAL so readers (status polls) never block the writer during active parties.
db.pragma("journal_mode = WAL");
db.exec(`
  CREATE TABLE IF NOT EXISTS queue (
    id TEXT PRIMARY KEY,
    videoId TEXT NOT NULL,
    title TEXT NOT NULL,
    addedBy TEXT NOT NULL,
    position INTEGER NOT NULL
  );
  CREATE INDEX IF NOT EXISTS idx_queue_position ON queue(position);
  CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
  );
`);

const stmts = {
  loadQueue: db.prepare("SELECT id, videoId, title, addedBy FROM queue ORDER BY position ASC"),
  loadMeta: db.prepare("SELECT value FROM meta WHERE key = ?"),
  saveMeta: db.prepare("INSERT INTO meta(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value"),
  insertItem: db.prepare("INSERT INTO queue(id, videoId, title, addedBy, position) VALUES(?, ?, ?, ?, ?)"),
  deleteItem: db.prepare("DELETE FROM queue WHERE id = ?"),
  clearQueue: db.prepare("DELETE FROM queue"),
  maxPos: db.prepare("SELECT COALESCE(MAX(position), -1) AS m FROM queue"),
  reindex: db.prepare("UPDATE queue SET position = ? WHERE id = ?"),
};

// In-memory mirror of the DB — all reads serve from here, writes go through both.
// currentIndex conventions:
//   -1                 → queue empty, nothing has played yet
//   0..queue.length-1  → playing this index
//   queue.length       → past the end (finished playing everything)
const state = {
  queue: stmts.loadQueue.all(),
  currentIndex: Number(stmts.loadMeta.get("currentIndex")?.value ?? -1),
};
// Clamp in case the DB was edited out-of-band or the queue shrank while stopped.
if (state.currentIndex > state.queue.length) state.currentIndex = state.queue.length;
if (state.currentIndex < -1) state.currentIndex = -1;

function saveCurrentIndex() {
  stmts.saveMeta.run("currentIndex", String(state.currentIndex));
}

// Rewrite every row's position column to match the in-memory array.
// Cheap at party-scale (<1k rows) and avoids gap/reshuffle bookkeeping after
// remove/reorder. Wrapped in a transaction so the DB never sees a half-written order.
function reindexAll() {
  const tx = db.transaction(() => {
    state.queue.forEach((item, i) => stmts.reindex.run(i, item.id));
  });
  tx();
}

// Open SSE connections. Every mutation calls broadcast() to push the full state
// to every client — small payload, simpler than diffing.
const clients = new Set();

function broadcast() {
  const payload = `data: ${JSON.stringify(state)}\n\n`;
  for (const res of clients) res.write(payload);
}

// Accepts bare 11-char IDs, youtu.be/*, youtube.com/watch?v=*, /embed/*, /shorts/*, /v/*.
// Returns null for anything else so the caller can 400.
function extractVideoId(input) {
  const s = input.trim();
  if (/^[a-zA-Z0-9_-]{11}$/.test(s)) return s;
  try {
    const u = new URL(s);
    if (u.hostname === "youtu.be") return u.pathname.slice(1).split("/")[0];
    if (u.hostname.endsWith("youtube.com")) {
      if (u.pathname === "/watch") return u.searchParams.get("v");
      const m = u.pathname.match(/^\/(embed|shorts|v)\/([^/?]+)/);
      if (m) return m[2];
    }
  } catch {}
  return null;
}

// oEmbed gives us the title without needing an API key or auth.
async function fetchTitle(videoId) {
  try {
    const r = await fetch(
      `https://www.youtube.com/oembed?url=https://www.youtube.com/watch?v=${videoId}&format=json`
    );
    if (!r.ok) return null;
    const j = await r.json();
    return j.title || null;
  } catch {
    return null;
  }
}

app.get("/", (_req, res) => {
  res.sendFile(join(__dirname, "views", "add.html"));
});

app.get("/player", (_req, res) => {
  res.sendFile(join(__dirname, "views", "player.html"));
});

app.get("/api/state", (_req, res) => {
  res.json(state);
});

// Resolve the URL the QR code should point at. When the player is loaded on
// localhost, we can't just use location.origin client-side — phones can't reach it.
// Order: explicit PUBLIC_URL env → ngrok's local API → reverse-proxy headers → request host.
let publicUrlCache = { url: null, at: 0 };
async function resolvePublicUrl(req) {
  if (process.env.PUBLIC_URL) return process.env.PUBLIC_URL;
  const now = Date.now();
  // 15s cache — long enough to avoid hammering ngrok on every /api/config hit,
  // short enough that starting/stopping ngrok mid-party is picked up quickly.
  if (publicUrlCache.url && now - publicUrlCache.at < 15000) return publicUrlCache.url;
  try {
    // Short timeout because ngrok may not be running — we don't want to block /api/config.
    const r = await fetch("http://127.0.0.1:4040/api/tunnels", { signal: AbortSignal.timeout(500) });
    if (r.ok) {
      const j = await r.json();
      const https = j.tunnels?.find((t) => t.public_url?.startsWith("https://"));
      const any = https || j.tunnels?.[0];
      if (any?.public_url) {
        publicUrlCache = { url: any.public_url, at: now };
        return any.public_url;
      }
    }
  } catch {}
  const proto = req.headers["x-forwarded-proto"] || req.protocol;
  const host = req.headers["x-forwarded-host"] || req.headers.host;
  return `${proto}://${host}`;
}

app.get("/api/config", async (req, res) => {
  const base = await resolvePublicUrl(req);
  res.json({ addUrl: base.replace(/\/$/, "") + "/" });
});

// SSE stream. X-Accel-Buffering disables nginx buffering; harmless elsewhere.
// First write seeds the client with current state so it doesn't have to GET /api/state.
app.get("/api/events", (req, res) => {
  res.set({
    "Content-Type": "text/event-stream",
    "Cache-Control": "no-cache",
    Connection: "keep-alive",
    "X-Accel-Buffering": "no",
  });
  res.flushHeaders();
  res.write(`data: ${JSON.stringify(state)}\n\n`);
  clients.add(res);
  req.on("close", () => clients.delete(res));
});

app.post("/api/add", async (req, res) => {
  const { url, addedBy } = req.body || {};
  const videoId = extractVideoId(url || "");
  if (!videoId) return res.status(400).json({ error: "Invalid YouTube URL" });
  const title = (await fetchTitle(videoId)) || videoId;
  const item = {
    id: Math.random().toString(36).slice(2, 10),
    videoId,
    title,
    addedBy: (addedBy || "").trim().slice(0, 40) || "anon",
  };
  // Append at the end. position is independent of array index so we can reorder later.
  const nextPos = stmts.maxPos.get().m + 1;
  stmts.insertItem.run(item.id, item.videoId, item.title, item.addedBy, nextPos);
  state.queue.push(item);
  // First song added after startup / clear → start playing it.
  if (state.currentIndex === -1) {
    state.currentIndex = 0;
    saveCurrentIndex();
  }
  broadcast();
  res.json({ ok: true, item });
});

// Called by the player when a video ENDs, and by the skip button.
// Landing on queue.length is the "past the end" sentinel — stops playback
// cleanly and lets a future /api/add kick things off again.
app.post("/api/next", (_req, res) => {
  if (state.currentIndex < state.queue.length - 1) {
    state.currentIndex++;
  } else {
    state.currentIndex = state.queue.length;
  }
  saveCurrentIndex();
  broadcast();
  res.json({ ok: true });
});

app.post("/api/prev", (_req, res) => {
  if (state.currentIndex > 0) state.currentIndex--;
  saveCurrentIndex();
  broadcast();
  res.json({ ok: true });
});

app.post("/api/jump", (req, res) => {
  const { index } = req.body || {};
  if (typeof index === "number" && index >= 0 && index < state.queue.length) {
    state.currentIndex = index;
    saveCurrentIndex();
    broadcast();
    return res.json({ ok: true });
  }
  res.status(400).json({ error: "bad index" });
});

app.post("/api/remove", (req, res) => {
  const { id } = req.body || {};
  const idx = state.queue.findIndex((x) => x.id === id);
  if (idx === -1) return res.status(404).json({ error: "not found" });
  stmts.deleteItem.run(id);
  state.queue.splice(idx, 1);
  // Keep currentIndex pointing at the same song (or correct sentinel):
  //   removed item was *before* current → shift current down by one
  //   removed item *was* current and it was the last one → land on the past-end sentinel
  //   (otherwise currentIndex already points at the correct next song)
  if (idx < state.currentIndex) state.currentIndex--;
  else if (idx === state.currentIndex && state.currentIndex >= state.queue.length) {
    state.currentIndex = state.queue.length;
  }
  reindexAll();
  saveCurrentIndex();
  broadcast();
  res.json({ ok: true });
});

// Accepts the full new order as an array of ids. Validates it's a permutation of
// the current set — we don't accept partial reorders or use this to also add/remove.
app.post("/api/reorder", (req, res) => {
  const { ids } = req.body || {};
  if (!Array.isArray(ids) || ids.length !== state.queue.length) {
    return res.status(400).json({ error: "ids length mismatch" });
  }
  const byId = new Map(state.queue.map((x) => [x.id, x]));
  const next = [];
  for (const id of ids) {
    const item = byId.get(id);
    if (!item) return res.status(400).json({ error: `unknown id ${id}` });
    next.push(item);
  }
  if (next.length !== byId.size) return res.status(400).json({ error: "duplicate or missing id" });

  // Track the currently-playing item by id so the song doesn't change under the
  // audience when someone drags things around. If it got removed (shouldn't happen
  // given the validation above) fall back to the past-end sentinel.
  const currentId = state.queue[state.currentIndex]?.id ?? null;
  state.queue = next;
  if (currentId) {
    const newIdx = state.queue.findIndex((x) => x.id === currentId);
    state.currentIndex = newIdx === -1 ? state.queue.length : newIdx;
  }
  reindexAll();
  saveCurrentIndex();
  broadcast();
  res.json({ ok: true });
});

app.post("/api/clear", (_req, res) => {
  stmts.clearQueue.run();
  state.queue = [];
  state.currentIndex = -1;
  saveCurrentIndex();
  broadcast();
  res.json({ ok: true });
});

const PORT = process.env.PORT || 3000;
app.listen(PORT, () => {
  console.log(`singtube on http://localhost:${PORT}`);
  console.log(`  add:    http://localhost:${PORT}/`);
  console.log(`  player: http://localhost:${PORT}/player`);
  if (process.env.TUNNEL !== "0") startNgrok(PORT);
});

// Spawn ngrok as a child process so phones on other networks can reach the app
// without the user juggling a second terminal. Reuses whatever authtoken the
// ngrok CLI is already configured with. Set TUNNEL=0 to skip.
let ngrokProc = null;
function startNgrok(port) {
  try {
    ngrokProc = spawn("ngrok", ["http", String(port), "--log=stdout"], {
      stdio: ["ignore", "ignore", "ignore"],
    });
  } catch (err) {
    console.warn("\n⚠️  could not start ngrok:", err.message);
    console.warn("   install ngrok (https://ngrok.com/download) or run with TUNNEL=0\n");
    return;
  }
  ngrokProc.on("error", (err) => {
    if (err.code === "ENOENT") {
      console.warn("\n⚠️  `ngrok` not found on PATH — running locally only.");
      console.warn("   install ngrok (https://ngrok.com/download) or run with TUNNEL=0\n");
    } else {
      console.warn("\n⚠️  ngrok error:", err.message, "\n");
    }
    ngrokProc = null;
  });
  ngrokProc.on("exit", (code) => {
    if (code !== 0 && code !== null) console.warn(`⚠️  ngrok exited with code ${code}`);
    ngrokProc = null;
  });
  pollForTunnelUrl();
}

async function pollForTunnelUrl() {
  const deadline = Date.now() + 10_000;
  while (Date.now() < deadline) {
    if (!ngrokProc) return; // ngrok bailed out
    try {
      const r = await fetch("http://127.0.0.1:4040/api/tunnels", { signal: AbortSignal.timeout(400) });
      if (r.ok) {
        const j = await r.json();
        const t = j.tunnels?.find((x) => x.public_url?.startsWith("https://")) || j.tunnels?.[0];
        if (t?.public_url) {
          console.log("\n🎤  public URL ready");
          console.log(`     add:    ${t.public_url}/`);
          console.log(`     player: ${t.public_url}/player\n`);
          return;
        }
      }
    } catch {}
    await new Promise((r) => setTimeout(r, 300));
  }
  console.warn("⚠️  ngrok tunnel didn't come up within 10s — check `ngrok` config.");
}

function shutdown() {
  if (ngrokProc) {
    try { ngrokProc.kill("SIGTERM"); } catch {}
    ngrokProc = null;
  }
}
process.on("SIGINT", () => { shutdown(); process.exit(0); });
process.on("SIGTERM", () => { shutdown(); process.exit(0); });
process.on("exit", shutdown);
