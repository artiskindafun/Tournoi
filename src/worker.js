// Tournoi : sert l'app et garde toutes les données synchronisées en direct
// entre tous les appareils connectés (WebSockets + Durable Object).
// Deux codes : le code HOST permet de tout modifier, le code INVITÉ permet de regarder.
// Sans code valide, on ne reçoit rien.
import { DurableObject } from "cloudflare:workers";

const OK_PATH = /^[\w\-\/]{1,200}$/;
const OK_CODE = /^\d{4,8}$/;
const MAX_FAILS = 10;          // essais ratés permis…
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
  getDoc(path) {
    const r = [...this.ctx.storage.sql.exec("SELECT data FROM docs WHERE path = ?", path)][0];
    return r ? JSON.parse(r.data) : null;
  }
  // Le joueur dans la banque de la ligue en cours, sinon null
  inBank(pid) {
    const s = this.getDoc("app/state");
    return s?.L?.[s.cur]?.bank?.find((p) => p.id === pid) || null;
  }
  isLinked(pid) {
    return [...this.ctx.storage.sql.exec("SELECT data FROM docs WHERE path LIKE 'insc/%'")].some((r) => {
      const d = JSON.parse(r.data);
      return d.st === "ok" && d.kind !== "cls" && d.pid === pid;
    });
  }
  getAuth(k) {
    const r = [...this.ctx.storage.sql.exec("SELECT v FROM auth WHERE k = ?", k)][0];
    return r ? JSON.parse(r.v) : null;
  }
  setAuth(k, v) {
    this.ctx.storage.sql.exec("INSERT INTO auth (k, v) VALUES (?, ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v", k, JSON.stringify(v));
  }
  codes() { return this.getAuth("codes"); } // { host: hash, guest: hash, guestPlain }
  salt() {
    let s = this.getAuth("salt");
    if (!s) { s = crypto.randomUUID(); this.setAuth("salt", s); }
    return s;
  }
  roleOf(ws) { return (ws.deserializeAttachment() || {}).role || null; }

  // Renvoie "host", "guest", null (mauvais code) ou "wait" (trop d'essais)
  async check(code) {
    const c = this.codes();
    if (!c || typeof code !== "string" || !OK_CODE.test(code)) return null;
    const now = Date.now();
    this.fails = this.fails.filter((t) => now - t < FAIL_WINDOW);
    if (this.fails.length >= MAX_FAILS) return "wait";
    const h = await sha(this.salt() + ":" + code);
    if (h === c.host) return "host";
    if (h === c.guest) return "guest";
    this.fails.push(now);
    return null;
  }

  info(role) {
    const c = this.codes();
    return { role, setup: !c, guestCode: role === "host" && c ? c.guestPlain : undefined };
  }

  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/api/ws") {
      if (request.headers.get("Upgrade") !== "websocket") return new Response("WebSocket attendu", { status: 426 });
      const pair = new WebSocketPair();
      this.ctx.acceptWebSocket(pair[1]);
      pair[1].serializeAttachment({ role: null });
      return new Response(null, { status: 101, webSocket: pair[0] });
    }
    return new Response("Introuvable", { status: 404 });
  }

  async webSocketMessage(ws, message) {
    let m;
    try { m = JSON.parse(message); } catch { return; }
    const reply = (o) => { try { ws.send(JSON.stringify({ ...o, id: m.id })); } catch {} };

    if (m.t === "hello" || m.t === "auth") {
      let role = null, wait = false;
      if (m.code) { const r = await this.check(m.code); if (r === "wait") wait = true; else role = r; }
      ws.serializeAttachment({ role });
      return reply({ t: m.t === "hello" ? "all" : "auth", ok: !!role, wait, docs: role ? this.all() : {}, ...this.info(role) });
    }
    if (m.t === "setup") {
      // Premier réglage (aucun code encore) ou changement par un host.
      if (this.codes() && this.roleOf(ws) !== "host") return reply({ t: "setup", ok: false });
      const host = String(m.host || ""), guest = String(m.guest || "");
      if (!OK_CODE.test(host) || !OK_CODE.test(guest) || host === guest) return reply({ t: "setup", ok: false });
      const salt = this.salt();
      this.setAuth("codes", { host: await sha(salt + ":" + host), guest: await sha(salt + ":" + guest), guestPlain: guest });
      ws.serializeAttachment({ role: "host" });
      return reply({ t: "setup", ok: true, docs: this.all(), ...this.info("host") });
    }
    if (m.t === "setGuest") {
      // Le host change seulement le code invité. Les invités déjà connectés doivent entrer le nouveau code.
      const c = this.codes();
      if (!c || this.roleOf(ws) !== "host") return reply({ t: "setGuest", ok: false });
      const guest = String(m.guest || ""), salt = this.salt(), gh = await sha(salt + ":" + guest);
      if (!OK_CODE.test(guest)) return reply({ t: "setGuest", ok: false, why: "format" });
      if (gh === c.host) return reply({ t: "setGuest", ok: false, why: "same" });
      this.setAuth("codes", { ...c, guest: gh, guestPlain: guest });
      for (const o of this.ctx.getWebSockets()) {
        let r = null; try { r = (o.deserializeAttachment() || {}).role } catch (e) {}
        if (r === "guest") { try { o.serializeAttachment({ role: null }); o.close(4001, "code invité changé") } catch (e) {} }
      }
      return reply({ t: "setGuest", ok: true, guestCode: guest });
    }
    if (m.t === "register") {
      // Un invité demande à être inscrit (ou dit quel joueur il est). Le host doit accepter.
      const att = ws.deserializeAttachment() || {};
      if (att.role !== "guest" && att.role !== "host") return reply({ t: "register", ok: false });
      const name = String(m.name || "").replace(/[\u0000-\u001f<>]/g, "").trim().slice(0, 32);
      const pid = typeof m.pid === "string" && /^[\w\-]{1,40}$/.test(m.pid) ? m.pid : null;
      if (!name) return reply({ t: "register", ok: false, why: "name" });
      if ((att.n || 0) >= 6) return reply({ t: "register", ok: false, why: "many" });
      const waiting = [...this.ctx.storage.sql.exec("SELECT data FROM docs WHERE path LIKE 'insc/%'")].filter((r) => JSON.parse(r.data).st === "wait").length;
      if (waiting >= 80) return reply({ t: "register", ok: false, why: "full" });
      const rid = crypto.randomUUID().replace(/-/g, "").slice(0, 14);
      const cls = ["P", "S", "3A", "2A", "A", "B", "C", "D"].includes(m.cls) ? m.cls : "";
      const kind = m.kind === "cls" ? "cls" : "join";
      if (kind === "cls" && (!pid || !cls)) return reply({ t: "register", ok: false });
      let doc = { id: rid, name, pid, cls, kind, st: "wait", ts: Date.now() };
      // Déjà dans la banque et pas sur un autre téléphone : accepté tout de suite.
      const known = kind === "join" && pid ? this.inBank(pid) : null;
      if (known && !this.isLinked(pid)) doc = { ...doc, name: known.name, cls: known.cls || "", st: "ok", here: "in" };
      this.ctx.storage.sql.exec("INSERT INTO docs (path, data) VALUES (?, ?)", "insc/" + rid, JSON.stringify(doc));
      ws.serializeAttachment({ ...att, n: (att.n || 0) + 1 });
      this.broadcast(ws, { t: "doc", path: "insc/" + rid, data: doc });
      return reply({ t: "register", ok: true, rid, doc });
    }
    if (m.t === "here") {
      // Un joueur déjà accepté dit s'il joue ce soir. L'app du host l'inscrit toute seule.
      const att = ws.deserializeAttachment() || {};
      if (!att.role || (att.h || 0) >= 40 || typeof m.rid !== "string" || !/^[\w\-]{1,40}$/.test(m.rid)) return reply({ t: "here", ok: false });
      const cur = this.getDoc("insc/" + m.rid);
      if (!cur || cur.st !== "ok" || !cur.pid || cur.kind === "cls" || !this.inBank(cur.pid)) return reply({ t: "here", ok: false });
      const doc = { ...cur, here: m.on ? "in" : "out" };
      this.ctx.storage.sql.exec("UPDATE docs SET data = ? WHERE path = ?", JSON.stringify(doc), "insc/" + m.rid);
      ws.serializeAttachment({ ...att, h: (att.h || 0) + 1 });
      this.broadcast(ws, { t: "doc", path: "insc/" + m.rid, data: doc });
      return reply({ t: "here", ok: true, doc });
    }
    if (m.t === "leave") { ws.serializeAttachment({ role: null }); return reply({ t: "leave", ok: true }); }

    // Écritures : seulement pour le host
    if (m.t !== "set" && m.t !== "del") return;
    if (this.roleOf(ws) !== "host") return reply({ t: "denied" });
    if (typeof m.path !== "string" || !OK_PATH.test(m.path)) return;
    if (m.t === "set") {
      const text = JSON.stringify(m.data);
      if (text.length > 1_900_000) return;
      this.ctx.storage.sql.exec("INSERT INTO docs (path, data) VALUES (?, ?) ON CONFLICT(path) DO UPDATE SET data = excluded.data", m.path, text);
      this.broadcast(ws, { t: "doc", path: m.path, data: m.data });
    } else {
      this.ctx.storage.sql.exec("DELETE FROM docs WHERE path = ?", m.path);
      this.broadcast(ws, { t: "doc", path: m.path, data: null });
    }
  }

  // N'envoie qu'aux appareils qui ont un code valide
  broadcast(from, obj) {
    const text = JSON.stringify(obj);
    for (const w of this.ctx.getWebSockets()) {
      if (w !== from && this.roleOf(w)) { try { w.send(text); } catch {} }
    }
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
