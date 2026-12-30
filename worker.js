import { DurableObject } from "cloudflare:workers";

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const m = url.pathname.match(/^\/room\/(\d{4})$/);
    if (!m) {
      return new Response("brawl-relay ok", { status: 200 });
    }
    if (request.headers.get("Upgrade") !== "websocket") {
      return new Response("Expected WebSocket", { status: 426 });
    }
    const stub = env.ROOMS.get(env.ROOMS.idFromName(m[1]));
    return stub.fetch(request);
  },
};

export class Room extends DurableObject {
  async fetch(request) {
    const url = new URL(request.url);
    const side = url.searchParams.get("side") === "1" ? "1" : "0";
    const other = side === "0" ? "1" : "0";

    // 若同侧重连，先关闭旧连接
    for (const old of this.ctx.getWebSockets(side)) {
      try { old.close(1000, "replaced"); } catch {}
    }

    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);
    this.ctx.acceptWebSocket(server, [side]);

    // 双方都在房间时，互相发 _ready 开始握手
    const peers = this.ctx.getWebSockets(other);
    if (peers.length > 0) {
      const ready = JSON.stringify({ t: "_ready" });
      try { server.send(ready); } catch {}
      for (const p of peers) {
        try { p.send(ready); } catch {}
      }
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
    const side = this.ctx.getTags(ws)[0];
    const other = side === "0" ? "1" : "0";
    const left = JSON.stringify({ t: "_left" });
    for (const p of this.ctx.getWebSockets(other)) {
      try { p.send(left); } catch {}
    }
  }
}
