// 余温社真人匹配后端：Cloudflare Workers + Durable Objects
// 隐私设计：不收集身份信息，昵称由前端传入；聊天消息只转发不落库；
// 会话结束（45分钟或任一方离开）房间即销毁。
const SESSION_MS = 45 * 60 * 1000;

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/ws") {
      if (request.headers.get("Upgrade") !== "websocket") {
        return new Response("expected websocket", { status: 426 });
      }
      // 全部匹配请求进同一个 Matcher 对象，保证队列一致
      const id = env.MATCHER.idFromName("global");
      return env.MATCHER.get(id).fetch(request);
    }
    if (url.pathname === "/health") {
      return Response.json({ ok: true, service: "yuwenshe-match" });
    }
    return new Response("余温社匹配服务", { status: 200 });
  },
};

export class Matcher {
  constructor(state) {
    this.state = state;
    this.waiting = []; // {ws, nick, role, joinedAt}
    this.rooms = new Map(); // roomId -> {a, b, timer}
    this.peerOf = new Map(); // ws -> {roomId, peer, nick, role}
  }

  async fetch(request) {
    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);
    server.accept();
    server.addEventListener("message", (ev) => this.onMessage(server, ev));
    server.addEventListener("close", () => this.onClose(server));
    server.addEventListener("error", () => this.onClose(server));
    return new Response(null, { status: 101, webSocket: client });
  }

  send(ws, obj) {
    try { ws.send(JSON.stringify(obj)); } catch {}
  }

  onMessage(ws, ev) {
    let msg;
    try { msg = JSON.parse(ev.data); } catch { return; }
    if (msg.type === "join") {
      const nick = String(msg.nick || "匿名").slice(0, 16);
      const role = msg.role === "volunteer" ? "volunteer" : "seeker";
      this.waiting = this.waiting.filter((w) => w.ws !== ws);
      // 规则（主人定）：只能志愿者匹配用户，倾诉者之间不互配，志愿者之间不互配
      let idx = this.waiting.findIndex((w) => w.role !== role);
      if (idx >= 0) {
        const other = this.waiting.splice(idx, 1)[0];
        this.startRoom(other, { ws, nick, role });
      } else {
        this.waiting.push({ ws, nick, role, joinedAt: Date.now() });
        this.send(ws, { type: "waiting", queue: this.waiting.length });
      }
    } else if (msg.type === "chat") {
      const info = this.peerOf.get(ws);
      if (!info) return;
      const text = String(msg.text || "").slice(0, 500);
      if (!text) return;
      this.send(info.peer, { type: "chat", text, from: info.nick, at: Date.now() });
    } else if (msg.type === "leave") {
      this.endRoom(ws, "对方已离开本次陪伴");
      this.waiting = this.waiting.filter((w) => w.ws !== ws);
    } else if (msg.type === "ping") {
      this.send(ws, { type: "pong" });
    }
  }

  startRoom(a, b) {
    const roomId = crypto.randomUUID();
    const endsAt = Date.now() + SESSION_MS;
    const timer = setTimeout(() => {
      this.send(a.ws, { type: "ended", reason: "45分钟陪伴时间到了，愿余温常在。" });
      this.send(b.ws, { type: "ended", reason: "45分钟陪伴时间到了，愿余温常在。" });
      this.rooms.delete(roomId);
      this.peerOf.delete(a.ws);
      this.peerOf.delete(b.ws);
    }, SESSION_MS);
    this.rooms.set(roomId, { a, b, timer });
    this.peerOf.set(a.ws, { roomId, peer: b.ws, nick: a.nick, role: a.role });
    this.peerOf.set(b.ws, { roomId, peer: a.ws, nick: b.nick, role: b.role });
    this.send(a.ws, { type: "matched", peerNick: b.nick, peerRole: b.role, endsAt });
    this.send(b.ws, { type: "matched", peerNick: a.nick, peerRole: a.role, endsAt });
  }

  endRoom(ws, reason) {
    const info = this.peerOf.get(ws);
    if (!info) return;
    const room = this.rooms.get(info.roomId);
    if (room) { clearTimeout(room.timer); this.rooms.delete(info.roomId); }
    this.send(info.peer, { type: "ended", reason });
    this.peerOf.delete(ws);
    this.peerOf.delete(info.peer);
  }

  onClose(ws) {
    this.waiting = this.waiting.filter((w) => w.ws !== ws);
    this.endRoom(ws, "对方已离开本次陪伴");
  }
}
