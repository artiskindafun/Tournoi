// Tournoi : sert l'app et garde toutes les données synchronisées en direct
// entre tous les appareils connectés (WebSockets + Durable Object).
import { DurableObject } from "cloudflare:workers";

const OK_PATH = /^[\w\-\/]{1,200}$/;

export class Room extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    ctx.storage.sql.exec(
      "CREATE TABLE IF NOT EXISTS docs (path TEXT PRIMARY KEY, data TEXT NOT NULL)"
    );
  }

  all() {
    const out = {};
    for (const row of this.ctx.storage.sql.exec("SELECT path, data FROM docs")) {
      out[row.path] = JSON.parse(row.data);
    }
    return out;
  }

  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/api/ws") {
      if (request.headers.get("Upgrade") !== "websocket") {
        return new Response("WebSocket attendu", { status: 426 });
      }
      const pair = new WebSocketPair();
      this.ctx.acceptWebSocket(pair[1]);
      return new Response(null, { status: 101, webSocket: pair[0] });
    }
    if (url.pathname === "/api/state") return Response.json(this.all());
    return new Response("Introuvable", { status: 404 });
  }

  webSocketMessage(ws, message) {
    let m;
    try { m = JSON.parse(message); } catch { return; }
    if (m.t === "hello") {
      ws.send(JSON.stringify({ t: "all", docs: this.all() }));
      return;
    }
    if (typeof m.path !== "string" || !OK_PATH.test(m.path)) return;
    if (m.t === "set") {
      const text = JSON.stringify(m.data);
      if (text.length > 1_900_000) return;
      this.ctx.storage.sql.exec(
        "INSERT INTO docs (path, data) VALUES (?, ?) ON CONFLICT(path) DO UPDATE SET data = excluded.data",
        m.path, text
      );
      this.broadcast(ws, { t: "doc", path: m.path, data: m.data });
    } else if (m.t === "del") {
      this.ctx.storage.sql.exec("DELETE FROM docs WHERE path = ?", m.path);
      this.broadcast(ws, { t: "doc", path: m.path, data: null });
    }
  }

  broadcast(from, obj) {
    const text = JSON.stringify(obj);
    for (const w of this.ctx.getWebSockets()) {
      if (w !== from) { try { w.send(text); } catch {} }
    }
  }

  webSocketClose(ws, code) {
    try { ws.close(code, "bye"); } catch {}
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname.startsWith("/api/")) {
      const room = env.ROOM.get(env.ROOM.idFromName("tournoi"));
      return room.fetch(request);
    }
    return env.ASSETS.fetch(request);
  },
};
