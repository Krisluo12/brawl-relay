import { DurableObject } from "cloudflare:workers";

const CORS = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Methods": "GET, OPTIONS",
  "Cache-Control": "no-store",
};

export default {
  async fetch(request, env) {
    if (request.method === "OPTIONS") {
      return new Response(null, { status: 204, headers: CORS });
    }
    const url = new URL(request.url);
    if (url.pathname === "/rooms") {
      const lobby = env.ROOMS.get(env.ROOMS.idFromName("__lobby__"));
      return lobby.fetch(new Request("https://lobby/__lobby/list"));
    }
    const m = url.pathname.match(/^\/room\/(\d{4})$/);
    if (!m) {
      return new Response("brawl-relay ok", { status: 200, headers: CORS });
    }
    if (request.headers.get("Upgrade") !== "websocket") {
      return new Response("Expected WebSocket", { status: 426 });
    }
    const stub = env.ROOMS.get(env.ROOMS.idFromName(m[1]));
    return stub.fetch(request);
  },
};

export class Room extends DurableObject {
  _lobby(action, code) {
    if (!code) return;
    const lobby = this.env.ROOMS.get(this.env.ROOMS.idFromName("__lobby__"));
    this.ctx.waitUntil(
      lobby.fetch(
        new Request(`https://lobby/__lobby/${action}`, {
          method: "POST",
          body: JSON.stringify({ code }),
        })
      ).catch(() => {})
    );
  }

  async fetch(request) {
    const url = new URL(request.url);

    // 大厅列表接口（复用同一个 Durable Object 类，无需新增迁移）
    if (url.pathname === "/__lobby/list") {
      const now = Date.now();
      const map = await this.ctx.storage.list({ prefix: "r:" });
      const rooms = [];
      for (const [k, v] of map) {
        if (now - (v.created || 0) > 10 * 60 * 1000) {
          this.ctx.waitUntil(this.ctx.storage.delete(k));
        } else {
          rooms.push(v);
        }
      }
      rooms.sort((a, b) => (b.created || 0) - (a.created || 0));
      return new Response(JSON.stringify({ rooms }), {
        headers: { ...CORS, "Content-Type": "application/json" },
      });
    }
    if (url.pathname === "/__lobby/open") {
      const { code } = await request.json();
      if (code) await this.ctx.storage.put("r:" + code, { code, created: Date.now() });
      return new Response("ok");
    }
    if (url.pathname === "/__lobby/close") {
      const { code } = await request.json();
      if (code) await this.ctx.storage.delete("r:" + code);
      return new Response("ok");
    }

    // 房间 WebSocket 转发
    const m = url.pathname.match(/^\/room\/(\d{4})$/);
    const code = m ? m[1] : "";
    const side = url.searchParams.get("side") === "1" ? "1" : "0";
    const other = side === "0" ? "1" : "0";

    for (const old of this.ctx.getWebSockets(side)) {
      try { old.close(1000, "replaced"); } catch {}
    }

    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);
    this.ctx.acceptWebSocket(server, [side, "c:" + code]);

    const peers = this.ctx.getWebSockets(other);
    if (peers.length > 0) {
      this._lobby("close", code);
      const ready = JSON.stringify({ t: "_ready" });
      try { server.send(ready); } catch {}
      for (const p of peers) {
        try { p.send(ready); } catch {}
      }
    } else if (side === "0") {
      this._lobby("open", code);
    }

    return new Response(null, { status: 101, webSocket: client });
  }

  webSocketMessage(ws, message) {
    const side = this.ctx.getTags(ws)[0];
    const other = side === "0" ? "1" : "0";
    for (const p of this.ctx.getWebSockets(other)) {
      try { p.send(message); } catch {}
    }
  }

  webSocketClose(ws) {
    this._notifyLeft(ws);
  }

  webSocketError(ws) {
    this._notifyLeft(ws);
  }

  _notifyLeft(ws) {
    const tags = this.ctx.getTags(ws);
    const side = tags[0];
    const codeTag = tags.find((t) => t.startsWith("c:"));
    const code = codeTag ? codeTag.slice(2) : "";
    if (side === "0" && code) {
      const stillHost = this.ctx.getWebSockets("0").filter((s) => s !== ws);
      if (stillHost.length === 0) this._lobby("close", code);
    }
    const other = side === "0" ? "1" : "0";
    const left = JSON.stringify({ t: "_left" });
    for (const p of this.ctx.getWebSockets(other)) {
      try { p.send(left); } catch {}
    }
  }
}
