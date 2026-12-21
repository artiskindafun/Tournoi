// Tournoi : sert l'app et garde toutes les données synchronisées en direct
// entre tous les appareils connectés (WebSockets + Durable Object).
// Seuls les hosts (avec un code) peuvent modifier ; les invités regardent.
import { DurableObject } from "cloudflare:workers";

const OK_PATH = /^[\w\-\/]{1,200}$/;
const OK_CODE = /^\d{4,8}$/;
const MAX_FAILS = 8;          // essais ratés permis…
const FAIL_WINDOW = 10 * 60e3; // …par tranche de 10 minutes

async function sha(text) {
  const buf = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(text));
  return [...new Uint8Array(buf)].map((b) => b.toString(16).padStart(2, "0")).join("");
}

export class Room extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS docs (path TEXT PRIMARY KEY, data TEXT NOT NULL)");
    ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS auth (k TEXT PRIMARY KEY, v TEXT NOT NULL)");
    this.fails = [];
  }

  all() {
    const out = {};
    for (const row of this.ctx.storage.sql.exec("SELECT path, data FROM docs")) out[row.path] = JSON.parse(row.data);
    return out;
  }
  getAuth(k) {
    const r = [...this.ctx.storage.sql.exec("SELECT v FROM auth WHERE k = ?", k)][0];
    return r ? JSON.parse(r.v) : null;
  }
  setAuth(k, v) {
    this.ctx.storage.sql.exec(
      "INSERT INTO auth (k, v) VALUES (?, ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v", k, JSON.stringify(v));
  }
  hosts() { return this.getAuth("hosts") || []; }
  salt() {
    let s = this.getAuth("salt");
    if (!s) { s = crypto.randomUUID(); this.setAuth("salt", s); }
    return s;
  }
  isHost(ws) { return !!(ws.deserializeAttachment() || {}).host; }

  async check(code) {
    if (typeof code !== "string" || !OK_CODE.test(code)) return null;
    const now = Date.now();
    this.fails = this.fails.filter((t) => now - t < FAIL_WINDOW);
    if (this.fails.length >= MAX_FAILS) return { wait: true };
    const h = await sha(this.salt() + ":" + code);
    const who = this.hosts().find((x) => x.h === h);
    if (!who) { this.fails.push(now); return null; }
    return { name: who.name };
  }

  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/api/ws") {
      if (request.headers.get("Upgrade") !== "websocket") return new Response("WebSocket attendu", { status: 426 });
      const pair = new WebSocketPair();
      this.ctx.acceptWebSocket(pair[1]);
      pair[1].serializeAttachment({ host: false });
      return new Response(null, { status: 101, webSocket: pair[0] });
    }
    if (url.pathname === "/api/state") return Response.json(this.all());
    return new Response("Introuvable", { status: 404 });
  }

  async webSocketMessage(ws, message) {
    let m;
    try { m = JSON.parse(message); } catch { return; }
    const reply = (o) => { try { ws.send(JSON.stringify({ ...o, id: m.id })); } catch {} };

    if (m.t === "hello") {
      let host = false, who = null;
      if (m.code) { const r = await this.check(m.code); if (r && !r.wait) { host = true; who = r.name; } }
      ws.serializeAttachment({ host, who });
      reply({ t: "all", docs: this.all(), host, who, setup: this.hosts().length === 0 });
      return;
    }
    if (m.t === "auth") {
      const r = await this.check(m.code);
      if (r && r.wait) return reply({ t: "auth", ok: false, wait: true });
      if (!r) return reply({ t: "auth", ok: false });
      ws.serializeAttachment({ host: true, who: r.name });
      return reply({ t: "auth", ok: true, who: r.name });
    }
    if (m.t === "setup") {
      // Premier réglage des codes (aucun host encore) ou changement par un host.
      if (this.hosts().length && !this.isHost(ws)) return reply({ t: "setup", ok: false });
      const list = Array.isArray(m.codes) ? m.codes.slice(0, 2) : [];
      if (!list.length || list.some((c) => !OK_CODE.test(String(c.code || "")))) return reply({ t: "setup", ok: false });
      const salt = this.salt(), out = [];
      for (const c of list) out.push({ name: String(c.name || "Host").slice(0, 40), h: await sha(salt + ":" + c.code) });
      if (out.length === 2 && out[0].h === out[1].h) return reply({ t: "setup", ok: false, same: true });
      this.setAuth("hosts", out);
      ws.serializeAttachment({ host: true, who: out[0].name });
      return reply({ t: "setup", ok: true, who: out[0].name });
    }
    if (m.t === "guest") { ws.serializeAttachment({ host: false }); return reply({ t: "guest", ok: true }); }

    // Écritures : seulement pour les hosts
    if (m.t !== "set" && m.t !== "del") return;
    if (!this.isHost(ws)) return reply({ t: "denied" });
    if (typeof m.path !== "string" || !OK_PATH.test(m.path)) return;
    if (m.t === "set") {
      const text = JSON.stringify(m.data);
      if (text.length > 1_900_000) return;
      this.ctx.storage.sql.exec(
        "INSERT INTO docs (path, data) VALUES (?, ?) ON CONFLICT(path) DO UPDATE SET data = excluded.data", m.path, text);
      this.broadcast(ws, { t: "doc", path: m.path, data: m.data });
    } else {
      this.ctx.storage.sql.exec("DELETE FROM docs WHERE path = ?", m.path);
      this.broadcast(ws, { t: "doc", path: m.path, data: null });
    }
  }

  broadcast(from, obj) {
    const text = JSON.stringify(obj);
    for (const w of this.ctx.getWebSockets()) if (w !== from) { try { w.send(text); } catch {} }
  }

  webSocketClose(ws, code) { try { ws.close(code, "bye"); } catch {} }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname.startsWith("/api/")) return env.ROOM.get(env.ROOM.idFromName("tournoi")).fetch(request);
    return env.ASSETS.fetch(request);
  },
};
