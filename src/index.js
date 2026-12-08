// Boost City multiplayer server.
// One Durable Object per room relays player state, shots, hits, chat and
// kills between up to MAX_PLAYERS WebSocket clients. The game is
// client-authoritative: the server only validates, rate-limits and relays.
//
//   wss://<worker>/ws?room=main&name=Player
//
// Client -> server messages (JSON):
//   {t:"s", ...state}            player state, ~10/s (relayed to others)
//   {t:"shot", a:[x,y,z], b:[x,y,z], w:"rifle"}   tracer for others
//   {t:"hit", to:"id", d:12, v:0|1}            damage another player (or their vehicle)
//   {t:"kill", by:"id"}           "I was killed by id" (kill feed)
//   {t:"chat", m:"text"}
// Server -> client:
//   {t:"welcome", id, room, players:[{id,name}]}, {t:"join", id, name},
//   {t:"leave", id}, relayed messages carry {id, n:name}, {t:"full"}

const MAX_PLAYERS = 16;
const MAX_MSG = 2048;
const MAX_RATE = 40; // messages per second per client

const CORS = { "Access-Control-Allow-Origin": "*" };

function cleanName(s) {
  s = (s || "Player").replace(/[^A-Za-z0-9 _\-]/g, "").trim().slice(0, 16);
  return s || "Player";
}

function cleanRoom(s) {
  s = (s || "main").toLowerCase().replace(/[^a-z0-9\-]/g, "").slice(0, 24);
  return s || "main";
}

export class Room {
  constructor(state, env) {
    this.state = state;
    this.rate = new Map(); // id -> {t, n}
  }

  peers() {
    return this.state.getWebSockets().map((ws) => ({ ws, a: ws.deserializeAttachment() || {} }));
  }

  send(ws, obj) {
    try { ws.send(JSON.stringify(obj)); } catch (e) {}
  }

  broadcast(obj, except) {
    const s = JSON.stringify(obj);
    for (const { ws } of this.peers()) {
      if (ws !== except) {
        try { ws.send(s); } catch (e) {}
      }
    }
  }

  async fetch(req) {
    const url = new URL(req.url);
    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);
    if (this.state.getWebSockets().length >= MAX_PLAYERS) {
      this.state.acceptWebSocket(server, ["full"]);
      this.send(server, { t: "full" });
      server.close(1013, "room full");
      return new Response(null, { status: 101, webSocket: client });
    }
    const id = crypto.randomUUID().replace(/-/g, "").slice(0, 8);
    const name = cleanName(url.searchParams.get("name"));
    const room = cleanRoom(url.searchParams.get("room"));
    this.state.acceptWebSocket(server, [id]);
    server.serializeAttachment({ id, name });
    const players = this.peers().filter((p) => p.a.id && p.a.id !== id).map((p) => ({ id: p.a.id, name: p.a.name }));
    this.send(server, { t: "welcome", id, room, players });
    this.broadcast({ t: "join", id, name }, server);
    return new Response(null, { status: 101, webSocket: client });
  }

  limited(id) {
    const now = Date.now();
    let r = this.rate.get(id);
    if (!r || now - r.t > 1000) { r = { t: now, n: 0 }; this.rate.set(id, r); }
    r.n += 1;
    return r.n > MAX_RATE;
  }

  async webSocketMessage(ws, raw) {
    if (typeof raw !== "string" || raw.length > MAX_MSG) return;
    const a = ws.deserializeAttachment() || {};
    if (!a.id || this.limited(a.id)) return;
    let m;
    try { m = JSON.parse(raw); } catch (e) { return; }
    if (!m || typeof m !== "object") return;
    switch (m.t) {
      case "s": case "shot":
        m.id = a.id; m.n = a.name;
        this.broadcast(m, ws);
        break;
      case "hit": {
        const d = Math.max(0, Math.min(200, Number(m.d) || 0));
        for (const t of this.state.getWebSockets(String(m.to || ""))) {
          this.send(t, { t: "hit", id: a.id, n: a.name, d, v: m.v ? 1 : 0 });
        }
        break;
      }
      case "kill": {
        let by = "";
        for (const p of this.peers()) if (p.a.id === m.by) by = p.a.name;
        this.broadcast({ t: "kill", id: a.id, n: a.name, by: String(m.by || ""), bn: by });
        break;
      }
      case "chat": {
        const text = String(m.m || "").replace(/[\u0000-\u001f]/g, "").slice(0, 120).trim();
        if (text) this.broadcast({ t: "chat", id: a.id, n: a.name, m: text });
        break;
      }
      case "ping":
        this.send(ws, { t: "pong", c: m.c });
        break;
    }
  }

  async webSocketClose(ws) {
    const a = ws.deserializeAttachment() || {};
    if (a.id) {
      this.rate.delete(a.id);
      this.broadcast({ t: "leave", id: a.id }, ws);
    }
  }

  async webSocketError(ws) {
    await this.webSocketClose(ws);
  }
}

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    if (url.pathname === "/ws") {
      if (req.headers.get("Upgrade") !== "websocket") {
        return new Response("Expected a WebSocket", { status: 426, headers: CORS });
      }
      const room = cleanRoom(url.searchParams.get("room"));
      const stub = env.ROOM.get(env.ROOM.idFromName(room));
      return stub.fetch(req);
    }
    return new Response("Boost City multiplayer server is running.", { headers: { "Content-Type": "text/plain", ...CORS } });
  },
};
