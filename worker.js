import { connect } from "cloudflare:sockets";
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
    if (url.pathname.startsWith("/holes") || url.pathname.startsWith("/auth") || url.pathname.startsWith("/admin") || url.pathname === "/report" || url.pathname === "/rate" || url.pathname === "/volunteers" || url.pathname === "/profile" || url.pathname === "/feedback") {
      const id = env.MATCHER.idFromName("global");
      try {
        const headers = new Headers(request.headers);
        if (env.SMTP_USER) headers.set("x-smtp-user", env.SMTP_USER);
        if (env.SMTP_PASS) headers.set("x-smtp-pass", env.SMTP_PASS);
        const doReq = new Request("https://do" + url.pathname + url.search, {
          method: request.method, headers, body: request.body,
        });
        return await env.MATCHER.get(id).fetch(doReq);
      } catch (e) {
        return Response.json({ error: String(e && e.message || e) }, { status: 500, headers: { "Access-Control-Allow-Origin": "*" } });
      }
    }
    if (url.pathname === "/health") {
      return Response.json({ ok: true, service: "yuwenshe-match" });
    }
    return new Response("余温社匹配服务", { status: 200 });
  },
};

export class Matcher {
  constructor(state, env) {
    this.state = state;
    this.env = env;
    this.waiting = []; // {ws, nick, role, joinedAt}
    this.rooms = new Map(); // roomId -> {a, b, timer}
    this.peerOf = new Map(); // ws -> {roomId, peer, nick, role}
  }

  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname.startsWith("/holes")) return this.holesApi(request, url);
    if (url.pathname === "/report") return this.reportApi(request, url);
    if (url.pathname === "/feedback") return this.feedbackApi(request, url);
    if (url.pathname === "/rate" || url.pathname === "/volunteers" || url.pathname === "/profile") return this.rateApi(request, url);
    if (url.pathname.startsWith("/admin")) return this.adminApi(request, url);
    if (url.pathname.startsWith("/auth")) return this.authApi(request, url);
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
        const avatar = String(msg.avatar || "").slice(0, 24);
      const role = msg.role === "volunteer" ? "volunteer" : "seeker";
      const code = String(msg.code || "").slice(0, 12);
      const reason = String(msg.reason || "").slice(0, 160);
      const tags = Array.isArray(msg.tags) ? msg.tags.slice(0, 12).map((t) => String(t).slice(0, 12)) : [];
      const want = Array.isArray(msg.want) ? msg.want.slice(0, 12).map((t) => String(t).slice(0, 12)) : [];
      this.waiting = this.waiting.filter((w) => w.ws !== ws);
      try {
        const sql = this.state.storage.sql;
        const mm = code.match(/^YW0*(\d+)$/);
        if (mm) {
          try { sql.exec("ALTER TABLE users ADD COLUMN banned INTEGER DEFAULT 0"); } catch(e) {}
          try { sql.exec("ALTER TABLE users ADD COLUMN banned_until INTEGER DEFAULT 0"); } catch(e) {}
          const br = [...sql.exec("SELECT banned, banned_until FROM users WHERE id = ?", Number(mm[1]))][0];
          if (br && br.banned && (!br.banned_until || br.banned_until > Date.now())) { this.send(ws, { type: "ended", reason: "该账号已被封禁，如有疑问请联系管理员。" }); return; }
        }
      } catch(e) {}
      // 断线重连：同编号在宽限期内回来，接回原房间
      if (code) {
        for (const [roomId, room] of this.rooms) {
          const side = room.a.code === code ? 'a' : room.b.code === code ? 'b' : null;
          if (side && room[side].disconnected) {
            clearTimeout(room.graceTimer);
            const me = room[side], peer = room[side === 'a' ? 'b' : 'a'];
            me.ws = ws; me.disconnected = false;
            this.peerOf.set(ws, { roomId, peer: peer.ws, nick: me.nick, role: me.role });
            const pi = this.peerOf.get(peer.ws); if (pi) pi.peer = ws;
            this.send(ws, { type: "matched", resumed: true, peerNick: peer.nick, peerRole: peer.role, peerAvatar: peer.avatar || "", peerTags: peer.tags || [], peerCode: peer.code || "", peerReason: peer.reason || "", endsAt: room.endsAt });
            this.send(peer.ws, { type: "peerBack" });
            return;
          }
        }
      }
      // 规则（主人定）：只能志愿者匹配用户；标签相似度高者优先，无相似则先来后到
      let bestIdx = -1, bestScore = -1;
      let blockedSet = new Set();
      try {
        const sql = this.state.storage.sql;
        sql.exec(`CREATE TABLE IF NOT EXISTS blocks (code TEXT, peer TEXT, created INTEGER, PRIMARY KEY(code, peer))`);
        [...sql.exec("SELECT peer FROM blocks WHERE code = ?", code)].forEach(r => blockedSet.add(r.peer));
        [...sql.exec("SELECT code FROM blocks WHERE peer = ?", code)].forEach(r => blockedSet.add(r.code));
      } catch(e) {}
      this.waiting.forEach((w, i) => {
        if (w.role === role) return;
        if (w.code && blockedSet.has(w.code)) return;
        const mine = new Set([...tags, ...want]);
        const theirs = new Set([...(w.tags || []), ...(w.want || [])]);
        let score = 0;
        mine.forEach((t) => { if (theirs.has(t)) score++; });
        if (score > bestScore) { bestScore = score; bestIdx = i; }
      });
      if (bestIdx >= 0) {
        const other = this.waiting.splice(bestIdx, 1)[0];
        this.startRoom(other, { ws, nick, role, avatar, tags, code, reason });
      } else {
        this.waiting.push({ ws, nick, role, avatar, tags, want, code, reason, joinedAt: Date.now() });
        this.send(ws, { type: "waiting", queue: this.waiting.length });
      }
    } else if (msg.type === "chat") {
      const info = this.peerOf.get(ws);
      if (!info) return;
      const text = String(msg.text || "").slice(0, 500);
      if (!text) return;
      this.send(info.peer, { type: "chat", text, from: info.nick, at: Date.now() });
    } else if (msg.type === "leave") {
      const r = String(msg.reason || "").slice(0, 60);
      const info = this.peerOf.get(ws);
      const leaverIsSeeker = info && info.role === "seeker";
      this.endRoom(ws, leaverIsSeeker
        ? (r ? "来访者先离开啦：" + r + "。辛苦你啦，先休息一下。" : "来访者先离开啦，辛苦你啦，先休息一下。")
        : (r ? "对方先离开啦：" + r + "。愿你今晚能睡个好觉。" : "对方先离开啦，愿你今晚能睡个好觉。"));
      this.waiting = this.waiting.filter((w) => w.ws !== ws);
    } else if (msg.type === "typing") {
      const info = this.peerOf.get(ws);
      if (info) this.send(info.peer, { type: "typing" });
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
    this.rooms.set(roomId, { a, b, timer, endsAt });
    this.peerOf.set(a.ws, { roomId, peer: b.ws, nick: a.nick, role: a.role });
    this.peerOf.set(b.ws, { roomId, peer: a.ws, nick: b.nick, role: b.role });
    this.send(a.ws, { type: "matched", peerNick: b.nick, peerRole: b.role, peerAvatar: b.avatar || "", peerTags: b.tags || [], peerCode: b.code || "", peerReason: b.reason || "", endsAt });
    this.send(b.ws, { type: "matched", peerNick: a.nick, peerRole: a.role, peerAvatar: a.avatar || "", peerTags: a.tags || [], peerCode: a.code || "", peerReason: a.reason || "", endsAt });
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
    const info = this.peerOf.get(ws);
    if (!info) return;
    const room = this.rooms.get(info.roomId);
    if (!room) { this.peerOf.delete(ws); return; }
    const side = room.a.ws === ws ? 'a' : 'b';
    room[side].disconnected = true;
    this.peerOf.delete(ws);
    this.send(info.peer, { type: "peerAway" });
    room.graceTimer = setTimeout(() => {
      this.send(info.peer, { type: "ended", reason: info.role === "seeker" ? "来访者先离开啦，辛苦你啦，先休息一下。" : "对方先离开啦，愿你今晚能睡个好觉。" });
      clearTimeout(room.timer);
      this.rooms.delete(info.roomId);
      this.peerOf.delete(info.peer);
    }, 5 * 60 * 1000);
  }

  corsHeaders() {
    return {
      "Access-Control-Allow-Origin": "*",
      "Access-Control-Allow-Methods": "GET,POST,OPTIONS",
      "Access-Control-Allow-Headers": "Content-Type",
    };
  }

  json(obj, status = 200) {
    return new Response(JSON.stringify(obj), {
      status,
      headers: { "Content-Type": "application/json", ...this.corsHeaders() },
    });
  }

  ensureTables() {
    const sql = this.state.storage.sql;
    sql.exec(`CREATE TABLE IF NOT EXISTS holes (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      code TEXT, tag TEXT, text TEXT, hugs INTEGER DEFAULT 0, created INTEGER
    )`);
    sql.exec(`CREATE TABLE IF NOT EXISTS hole_replies (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      hole_id INTEGER, author TEXT, text TEXT, created INTEGER
    )`);
    for (const stmt of [
      "ALTER TABLE holes ADD COLUMN avatar TEXT",
      "ALTER TABLE holes ADD COLUMN nick TEXT",
      "ALTER TABLE hole_replies ADD COLUMN code TEXT",
      "ALTER TABLE hole_replies ADD COLUMN avatar TEXT",
      "ALTER TABLE holes ADD COLUMN vol INTEGER DEFAULT 0",
      "ALTER TABLE hole_replies ADD COLUMN vol INTEGER DEFAULT 0",
    ]) { try { sql.exec(stmt); } catch (e) {} }
  }

  timeLabel(ts) {
    const diff = Date.now() - ts;
    const min = Math.floor(diff / 60000);
    if (min < 1) return "刚刚";
    if (min < 60) return min + "分钟前";
    const d = new Date(ts + 8 * 3600000);
    const now = new Date(Date.now() + 8 * 3600000);
    const hh = String(d.getUTCHours()).padStart(2, "0"), mm = String(d.getUTCMinutes()).padStart(2, "0");
    const sameDay = d.getUTCFullYear() === now.getUTCFullYear() && d.getUTCMonth() === now.getUTCMonth() && d.getUTCDate() === now.getUTCDate();
    if (sameDay) return "今天 " + hh + ":" + mm;
    const yest = new Date(now.getTime() - 86400000);
    if (d.getUTCFullYear() === yest.getUTCFullYear() && d.getUTCMonth() === yest.getUTCMonth() && d.getUTCDate() === yest.getUTCDate()) return "昨天 " + hh + ":" + mm;
    return (d.getUTCMonth() + 1) + "月" + d.getUTCDate() + "日 " + hh + ":" + mm;
  }

  async holesApi(request, url) {
    if (request.method === "OPTIONS") {
      return new Response(null, { headers: this.corsHeaders() });
    }
    this.ensureTables();
    const sql = this.state.storage.sql;
    const parts = url.pathname.split("/").filter(Boolean); // ["holes", id?, action?]

    if (request.method === "GET" && parts.length === 1) {
      const rows = [...sql.exec("SELECT * FROM holes ORDER BY id DESC LIMIT 100")];
      const holes = rows.map((r) => {
        const replies = [...sql.exec(
          "SELECT author, text, created, code, avatar, vol FROM hole_replies WHERE hole_id = ? ORDER BY id ASC LIMIT 50", r.id
        )].map((x) => ({ author: x.author, text: x.text, time: this.timeLabel(x.created) }));
        return { id: r.id, code: r.code, nick: r.nick || "", avatar: r.avatar || "", vol: r.vol || 0, tag: r.tag, text: r.text, hugs: r.hugs, time: this.timeLabel(r.created), replies };
      });
      return this.json({ holes });
    }

    if (request.method === "POST" && parts.length === 1) {
      const body = await request.json().catch(() => ({}));
      const text = String(body.text || "").trim().slice(0, 500);
      if (!text) return this.json({ error: "empty" }, 400);
      const code = String(body.code || "YW0000").slice(0, 12);
      const tag = ["tired", "quiet", "wronged", "sleepless"].includes(body.tag) ? body.tag : "tired";
      const avatar = String(body.avatar || "").slice(0, 24);
      const nick = String(body.nick || "").slice(0, 16);
      const cur = sql.exec(
        "INSERT INTO holes (code, tag, text, hugs, created, avatar, nick, vol) VALUES (?, ?, ?, 0, ?, ?, ?, ?)",
        code, tag, text, Date.now(), avatar, nick, body.vol ? 1 : 0
      );
      const row = [...sql.exec("SELECT last_insert_rowid() AS id")][0];
      return this.json({ id: row ? Number(row.id) : null });
    }

    if (request.method === "POST" && parts.length === 3 && parts[2] === "hug") {
      const body = await request.json().catch(() => ({}));
      const delta = body.delta === -1 ? -1 : 1;
      sql.exec("UPDATE holes SET hugs = MAX(0, hugs + ?) WHERE id = ?", delta, Number(parts[1]));
      const row = [...sql.exec("SELECT hugs FROM holes WHERE id = ?", Number(parts[1]))][0];
      return this.json({ hugs: row ? row.hugs : 0 });
    }

    if (request.method === "POST" && parts.length === 3 && parts[2] === "reply") {
      const body = await request.json().catch(() => ({}));
      const text = String(body.text || "").trim().slice(0, 200);
      if (!text) return this.json({ error: "empty" }, 400);
      const author = String(body.author || "匿名同伴").slice(0, 16);
      sql.exec(
        "INSERT INTO hole_replies (hole_id, author, text, created, code, avatar, vol) VALUES (?, ?, ?, ?, ?, ?, ?)",
        Number(parts[1]), author, text, Date.now(),
        String(body.code || "").slice(0, 12), String(body.avatar || "").slice(0, 24), body.vol ? 1 : 0
      );
      return this.json({ ok: true });
    }

    return this.json({ error: "not found" }, 404);
  }

  async hashPass(salt, password) {
    const data = new TextEncoder().encode(salt + ":" + password);
    const buf = await crypto.subtle.digest("SHA-256", data);
    return [...new Uint8Array(buf)].map((b) => b.toString(16).padStart(2, "0")).join("");
  }

  ensureUsers() {
    const sql = this.state.storage.sql;
    sql.exec(`CREATE TABLE IF NOT EXISTS users (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      account TEXT UNIQUE, nick TEXT, salt TEXT, pass_hash TEXT, created INTEGER
    )`);
    sql.exec(`CREATE TABLE IF NOT EXISTS verify_codes (
      account TEXT PRIMARY KEY, code TEXT, expires INTEGER, sent_at INTEGER
    )`);
    // YW001 预留给小乖（站长志愿者），不可登录
    const existing = [...sql.exec("SELECT id FROM users WHERE id = 1")];
    if (existing.length === 0) {
      sql.exec("INSERT INTO users (id, account, nick, salt, pass_hash, created) VALUES (1, 'xiaoguai', '小乖', 'reserved', 'reserved', ?)", Date.now());
    }
  }

  codeOf(id) { return "YW" + String(id).padStart(3, "0"); }

  async authApi(request, url) {
    if (request.method === "OPTIONS") return new Response(null, { headers: this.corsHeaders() });
    this.ensureUsers();
    const sql = this.state.storage.sql;
    const body = await request.json().catch(() => ({}));
    const account = String(body.account || "").trim();
    const password = String(body.password || "");

    if (url.pathname === "/auth/send-code" && request.method === "POST") {
      const isQQ = /^[1-9][0-9]{4,10}$/.test(account);
      if (!isQQ) return this.json({ error: "目前只支持QQ号注册，验证码将发到QQ邮箱" }, 400);
      const dup = [...sql.exec("SELECT id FROM users WHERE account = ?", account)];
      if (dup.length) return this.json({ error: "你已经注册过了，请选择登录" }, 409);
      const prev = [...sql.exec("SELECT sent_at FROM verify_codes WHERE account = ?", account)];
      if (prev.length && Date.now() - prev[0].sent_at < 60000) {
        return this.json({ error: "发送太频繁，请1分钟后再试" }, 429);
      }
      const code = String(Math.floor(100000 + Math.random() * 900000));
      sql.exec("INSERT OR REPLACE INTO verify_codes (account, code, expires, sent_at) VALUES (?, ?, ?, ?)",
        account, code, Date.now() + 5 * 60000, Date.now());
      try {
        await this.sendMailQQ(account + "@qq.com", code, request);
      } catch (e) {
        return this.json({ error: "验证码发送失败：" + (e.message || e) }, 500);
      }
      return this.json({ ok: true });
    }

    if (url.pathname === "/auth/register" && request.method === "POST") {
      const isQQ = /^[1-9][0-9]{4,10}$/.test(account);
      if (!isQQ) return this.json({ error: "目前只支持QQ号注册" }, 400);
      const vc = [...sql.exec("SELECT code, expires FROM verify_codes WHERE account = ?", account)];
      if (!vc.length || vc[0].code !== String(body.verifyCode || "") || vc[0].expires < Date.now()) {
        return this.json({ error: "验证码不对或已过期" }, 400);
      }
      sql.exec("DELETE FROM verify_codes WHERE account = ?", account);
      if (password.length < 6) return this.json({ error: "密码至少6位" }, 400);
      const nick = String(body.nick || "匿名").trim().slice(0, 16) || "匿名";
      const dup = [...sql.exec("SELECT id FROM users WHERE account = ?", account)];
      if (dup.length) return this.json({ error: "你已经注册过了，请选择登录" }, 409);
      if (account === "3962865850") {
        const salt = crypto.randomUUID();
        const hash = await this.hashPass(salt, password);
        sql.exec("UPDATE users SET account = ?, nick = ?, salt = ?, pass_hash = ? WHERE id = 1",
          account, nick, salt, hash);
        return this.json({ code: "YW001", nick });
      }
      const salt = crypto.randomUUID();
      const hash = await this.hashPass(salt, password);
      sql.exec("INSERT INTO users (account, nick, salt, pass_hash, created) VALUES (?, ?, ?, ?, ?)",
        account, nick, salt, hash, Date.now());
      const row = [...sql.exec("SELECT last_insert_rowid() AS id")][0];
      const id = Number(row.id);
      return this.json({ code: this.codeOf(id), nick });
    }

    if (url.pathname === "/auth/login" && request.method === "POST") {
      // 登录用编号（如 YW002），编号独一无二
      const m = account.toUpperCase().match(/^YW0*(\d+)$/);
      const rows = m
        ? [...sql.exec("SELECT * FROM users WHERE id = ?", Number(m[1]))]
        : [...sql.exec("SELECT * FROM users WHERE account = ?", account)];
      if (!rows.length) return this.json({ error: "编号不存在，请先注册" }, 404);
      const u = rows[0];
      const hash = await this.hashPass(u.salt, password);
      if (hash !== u.pass_hash) return this.json({ error: "密码不对" }, 401);
      try { sql.exec("ALTER TABLE users ADD COLUMN banned INTEGER DEFAULT 0"); } catch(e) {}
      try { sql.exec("ALTER TABLE users ADD COLUMN banned_until INTEGER DEFAULT 0"); } catch(e) {}
      const bannedRow = [...sql.exec("SELECT banned, banned_until FROM users WHERE id = ?", u.id)][0];
      if (bannedRow && bannedRow.banned && (!bannedRow.banned_until || bannedRow.banned_until > Date.now())) return this.json({ error: "该账号已被封禁，如有疑问请联系管理员" }, 403);
      return this.json({ code: this.codeOf(u.id), nick: u.nick });
    }

    if (url.pathname === "/auth/change-password" && request.method === "POST") {
      const m = String(body.code || "").toUpperCase().match(/^YW0*(\d+)$/);
      if (!m) return this.json({ error: "编号不对" }, 400);
      const rows = [...sql.exec("SELECT * FROM users WHERE id = ?", Number(m[1]))];
      if (!rows.length) return this.json({ error: "编号不存在" }, 404);
      const u = rows[0];
      const oldHash = await this.hashPass(u.salt, String(body.oldPassword || ""));
      if (oldHash !== u.pass_hash) return this.json({ error: "原密码不对" }, 401);
      const newPassword = String(body.newPassword || "");
      if (newPassword.length < 6) return this.json({ error: "新密码至少6位" }, 400);
      const salt = crypto.randomUUID();
      const hash = await this.hashPass(salt, newPassword);
      sql.exec("UPDATE users SET salt = ?, pass_hash = ? WHERE id = ?", salt, hash, u.id);
      return this.json({ ok: true, code: this.codeOf(u.id) });
    }

    return this.json({ error: "not found" }, 404);
  }


  async reportApi(request, url) {
    if (request.method === "OPTIONS") return new Response(null, { headers: this.corsHeaders() });
    const sql = this.state.storage.sql;
    sql.exec(`CREATE TABLE IF NOT EXISTS reports (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      code TEXT, peer TEXT, reason TEXT, created INTEGER
    )`);
    try { sql.exec("ALTER TABLE reports ADD COLUMN peer_code TEXT"); } catch(e) {}
    try { sql.exec("ALTER TABLE reports ADD COLUMN evidence TEXT"); } catch(e) {}
    const body = await request.json().catch(() => ({}));
    sql.exec(`CREATE TABLE IF NOT EXISTS blocks (code TEXT, peer TEXT, created INTEGER, PRIMARY KEY(code, peer))`);
    if (body.block && body.code && body.peerCode) sql.exec("INSERT OR IGNORE INTO blocks (code, peer, created) VALUES (?, ?, ?)", String(body.code).slice(0,12), String(body.peerCode).slice(0,12), Date.now());
    sql.exec("INSERT INTO reports (code, peer, reason, created, peer_code, evidence) VALUES (?, ?, ?, ?, ?, ?)",
      String(body.code || "").slice(0, 12), String(body.peer || "").slice(0, 24),
      String(body.reason || "").slice(0, 200), Date.now(),
      String(body.peerCode || "").slice(0, 12), String(body.evidence || "").slice(0, 4000));
    return this.json({ ok: true });
  }

  async rateApi(request, url) {
    if (request.method === "OPTIONS") return new Response(null, { headers: this.corsHeaders() });
    const sql = this.state.storage.sql;
    sql.exec(`CREATE TABLE IF NOT EXISTS ratings (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      vol_code TEXT, vol_nick TEXT, vol_avatar TEXT, stars INTEGER, text TEXT, created INTEGER
    )`);
    if (request.method === "POST") {
      const body = await request.json().catch(() => ({}));
      const stars = Math.max(1, Math.min(5, Number(body.stars) || 5));
      const volCode = String(body.volCode || "").toUpperCase().slice(0, 12);
      const raterCode = String(body.raterCode || "").toUpperCase().slice(0, 12);
      if (!/^YW\d+$/.test(volCode)) return this.json({ error: "no volunteer" }, 400);
      if (!/^YW\d+$/.test(raterCode) || raterCode === volCode) return this.json({ error: "评价者编号不对" }, 400);
      try { sql.exec("ALTER TABLE ratings ADD COLUMN rater_code TEXT"); } catch(e) {}
      const now = Date.now();
      const dup = [...sql.exec("SELECT COUNT(*) AS c FROM ratings WHERE rater_code = ? AND vol_code = ? AND created > ?", raterCode, volCode, now - 10 * 60000)][0];
      if (dup && dup.c > 0) return this.json({ error: "刚评价过，稍后再来" }, 429);
      const daily = [...sql.exec("SELECT COUNT(*) AS c FROM ratings WHERE rater_code = ? AND created > ?", raterCode, now - 86400000)][0];
      if (daily && daily.c >= 10) return this.json({ error: "今天评价次数已达上限" }, 429);
      sql.exec("INSERT INTO ratings (vol_code, vol_nick, vol_avatar, stars, text, created, rater_code) VALUES (?, ?, ?, ?, ?, ?, ?)",
        volCode, String(body.volNick || "志愿者").slice(0, 16),
        String(body.volAvatar || "").slice(0, 24), stars,
        String(body.text || "").trim().slice(0, 200), now, raterCode);
      return this.json({ ok: true });
    }
    if (url.pathname === "/profile") {
      const code = String(url.searchParams.get("code") || "").slice(0, 12);
      this.ensureTables();
      let holes = [], rating = null;
      const aliases = code === "YW001" ? ["YW001", "YW0001"] : code === "YW002" ? ["YW002", "YW7165"] : [code];
      try { holes = [...sql.exec("SELECT text, hugs, created FROM holes WHERE code IN (" + aliases.map(() => "?").join(",") + ") ORDER BY id DESC LIMIT 10", ...aliases)]
        .map(x => ({ text: x.text, hugs: x.hugs, time: this.timeLabel(x.created) })); } catch(e) {}
      try { const r = [...sql.exec("SELECT AVG(stars) AS avg, COUNT(*) AS cnt FROM ratings WHERE vol_code = ?", code)][0];
        if (r && r.cnt) rating = { avg: Math.round(r.avg * 10) / 10, count: r.cnt,
          comments: [...sql.exec("SELECT stars, text, created FROM ratings WHERE vol_code = ? AND text != '' ORDER BY id DESC LIMIT 10", code)]
            .map(c => ({ stars: c.stars, text: c.text, time: this.timeLabel(c.created) })) };
      } catch(e) {}
      return this.json({ code, holes, rating });
    }
    const rows = [...sql.exec(`SELECT vol_code, vol_nick, vol_avatar,
      AVG(stars) AS avg, COUNT(*) AS cnt FROM ratings GROUP BY vol_code ORDER BY avg DESC, cnt DESC LIMIT 30`)];
    const volunteers = rows.map((r) => {
      const comments = [...sql.exec(
        "SELECT stars, text, created FROM ratings WHERE vol_code = ? AND text != '' ORDER BY id DESC LIMIT 5", r.vol_code
      )].map((c) => ({ stars: c.stars, text: c.text, time: this.timeLabel(c.created) }));
      return { code: r.vol_code, nick: r.vol_nick, avatar: r.vol_avatar,
        avg: Math.round(r.avg * 10) / 10, count: r.cnt, comments };
    });
    return this.json({ volunteers });
  }

  async adminApi(request, url) {
    if (request.method === "OPTIONS") return new Response(null, { headers: this.corsHeaders() });
    const sql = this.state.storage.sql;
    this.ensureTables();
    let body = {};
    try { body = await request.json(); } catch (e) {}
    const code = String(body.code || "").toUpperCase();
    const m = code.match(/^YW0*(\d+)$/);
    if (!m || Number(m[1]) > 2) return this.json({ error: "无管理员权限" }, 403);
    this.adminFails = this.adminFails || new Map();
    const failRec = this.adminFails.get(code);
    if (failRec && failRec.count >= 5 && Date.now() - failRec.first < 10 * 60 * 1000) {
      return this.json({ error: "尝试次数过多，请10分钟后再试" }, 429);
    }
    const rows = [...sql.exec("SELECT * FROM users WHERE id = ?", Number(m[1]))];
    if (!rows.length) return this.json({ error: "无管理员权限" }, 403);
    const hash = await this.hashPass(rows[0].salt, String(body.password || ""));
    if (hash !== rows[0].pass_hash) {
      const rec = this.adminFails.get(code);
      if (!rec || Date.now() - rec.first >= 10 * 60 * 1000) this.adminFails.set(code, { count: 1, first: Date.now() });
      else rec.count++;
      return this.json({ error: "管理员密码不对" }, 401);
    }
    this.adminFails.delete(code);
    if (url.pathname === "/admin/stats") {
      const c = (q) => Number([...sql.exec(q)][0].c);
      return this.json({ users: c("SELECT COUNT(*) AS c FROM users WHERE account NOT LIKE 'reserved%'"),
        holes: c("SELECT COUNT(*) AS c FROM holes"), replies: c("SELECT COUNT(*) AS c FROM hole_replies"),
        waiting: this.waiting.length, chatting: this.rooms ? this.rooms.size * 2 : 0, reports: (() => { try { return c("SELECT COUNT(*) AS c FROM reports"); } catch(e) { return 0; } })() });
    }
    if (url.pathname === "/admin/users") {
      try { sql.exec("ALTER TABLE users ADD COLUMN banned INTEGER DEFAULT 0"); } catch(e) {}
      const rows = [...sql.exec("SELECT id, nick, created, banned FROM users WHERE account NOT LIKE 'reserved%' ORDER BY id ASC LIMIT 200")];
      return this.json({ users: rows.map(r => ({ code: "YW" + String(r.id).padStart(3, "0"), nick: r.nick || "", banned: !!r.banned, time: this.timeLabel(r.created) })) });
    }
    if (url.pathname === "/admin/unblock") {
      sql.exec(`CREATE TABLE IF NOT EXISTS blocks (code TEXT, peer TEXT, created INTEGER, PRIMARY KEY(code, peer))`);
      sql.exec("DELETE FROM blocks WHERE (code = ? AND peer = ?) OR (code = ? AND peer = ?)", String(body.a||""), String(body.b||""), String(body.b||""), String(body.a||""));
      return this.json({ ok: true });
    }
    if (url.pathname === "/admin/feedback") {
      try {
        sql.exec(`CREATE TABLE IF NOT EXISTS feedback (id INTEGER PRIMARY KEY AUTOINCREMENT, code TEXT, nick TEXT, text TEXT, created INTEGER)`);
        const rows = [...sql.exec("SELECT code, nick, text, created FROM feedback ORDER BY id DESC LIMIT 50")];
        return this.json({ feedback: rows.map(r => ({ code: r.code || '', nick: r.nick || '', text: r.text || '', time: this.timeLabel(r.created) })) });
      } catch (e) { return this.json({ feedback: [] }); }
    }
    if (url.pathname === "/admin/reports") {
      try {
        const rows = [...sql.exec("SELECT code, peer, reason, created, peer_code, evidence FROM reports ORDER BY id DESC LIMIT 50")];
        return this.json({ reports: rows.map(r => ({ code: r.code, peer: r.peer, peerCode: r.peer_code || '', reason: r.reason, evidence: r.evidence || '', time: this.timeLabel(r.created) })) });
      } catch (e) { return this.json({ reports: [] }); }
    }
    if (url.pathname === "/admin/ban" || url.pathname === "/admin/unban") {
      try { sql.exec("ALTER TABLE users ADD COLUMN banned INTEGER DEFAULT 0"); } catch(e) {}
      try { sql.exec("ALTER TABLE users ADD COLUMN banned_until INTEGER DEFAULT 0"); } catch(e) {}
      const target = String(body.target || "").toUpperCase().match(/^YW0*(\d+)$/);
      if (!target) return this.json({ error: "编号不对" }, 400);
      if (Number(target[1]) <= 2) return this.json({ error: "创始人账号不能封" }, 400);
      const days = Number(body.days || 0);
      const until = url.pathname === "/admin/ban" ? (days > 0 ? Date.now() + days * 86400000 : 0) : 0;
      sql.exec("UPDATE users SET banned = ?, banned_until = ? WHERE id = ?", url.pathname === "/admin/ban" ? 1 : 0, until, Number(target[1]));
      return this.json({ ok: true, target: body.target, banned: url.pathname === "/admin/ban" });
    }
    const dm = url.pathname.match(/^\/admin\/hole\/(\d+)\/delete$/);
    if (dm) {
      sql.exec("DELETE FROM hole_replies WHERE hole_id = ?", Number(dm[1]));
      sql.exec("DELETE FROM holes WHERE id = ?", Number(dm[1]));
      return this.json({ ok: true });
    }
    return this.json({ error: "not found" }, 404);
  }

  async feedbackApi(request, url) {
    if (request.method === "OPTIONS") return new Response(null, { headers: this.corsHeaders() });
    if (request.method !== "POST") return this.json({ error: "method" }, 405);
    let body = {}; try { body = await request.json(); } catch(e) {}
    const text = String(body.text || "").trim().slice(0, 1000);
    if (!text) return this.json({ error: "反馈内容不能为空" }, 400);
    const sql = this.state.storage.sql; this.ensureTables();
    sql.exec(`CREATE TABLE IF NOT EXISTS feedback (id INTEGER PRIMARY KEY AUTOINCREMENT, code TEXT, nick TEXT, text TEXT, created INTEGER)`);
    sql.exec("INSERT INTO feedback (code, nick, text, created) VALUES (?, ?, ?, ?)", String(body.code||"").slice(0,12), String(body.nick||"").slice(0,16), text, Date.now());
    try {
      const to = (this.env && this.env.SMTP_USER) || request.headers.get("x-smtp-user");
      if (to) await this.sendMailQQ(to, null, request, "余温社用户反馈", "来自：" + (body.nick||"匿名") + " " + (body.code||"") + "\r\n\r\n" + text);
    } catch(e) {}
    return this.json({ ok: true });
  }
  async sendMailQQ(to, code, request, subjectText, bodyText) {
    const user = (this.env && this.env.SMTP_USER) || (request && request.headers.get("x-smtp-user"));
    const pass = (this.env && this.env.SMTP_PASS) || (request && request.headers.get("x-smtp-pass"));
    if (!user || !pass) throw new Error("发信未配置");
    const socket = connect({ hostname: "smtp.qq.com", port: 465 }, { secureTransport: "on" });
    const writer = socket.writable.getWriter();
    const reader = socket.readable.getReader();
    const enc = new TextEncoder();
    const dec = new TextDecoder();
    let buf = "";
    async function readReply() {
      while (true) {
        const lines = buf.split("\r\n");
        for (let i = 0; i < lines.length - 1; i++) {
          if (/^\d{3} /.test(lines[i])) {
            const line = lines[i];
            buf = lines.slice(i + 1).join("\r\n");
            return line;
          }
        }
        const { value, done } = await reader.read();
        if (done) throw new Error("SMTP连接中断");
        buf += dec.decode(value);
      }
    }
    async function cmd(c, expect) {
      if (c) await writer.write(enc.encode(c + "\r\n"));
      const r = await readReply();
      if (expect && !r.startsWith(expect)) throw new Error("SMTP错误: " + r);
      return r;
    }
    const b64 = (str) => btoa(unescape(encodeURIComponent(str)));
    await cmd(null, "220");
    await cmd("EHLO yuwenshe", "250");
    await cmd("AUTH LOGIN", "334");
    await cmd(b64(user), "334");
    await cmd(b64(pass), "235");
    await cmd("MAIL FROM:<" + user + ">", "250");
    await cmd("RCPT TO:<" + to + ">", "250");
    await cmd("DATA", "354");
    const subject = "=?UTF-8?B?" + b64(subjectText || "余温社注册验证码") + "?=";
    const body = b64(bodyText || ("你好，这里是余温社。\r\n\r\n你的注册验证码是：" + code + "（5分钟内有效）\r\n\r\n如果不是你本人操作，请忽略这封邮件。"));
    await cmd([
      "From: =?UTF-8?B?" + b64("余温社") + "?= <" + user + ">",
      "To: <" + to + ">",
      "Subject: " + subject,
      "MIME-Version: 1.0",
      "Content-Type: text/plain; charset=UTF-8",
      "Content-Transfer-Encoding: base64",
      "",
      body,
      ".",
    ].join("\r\n"), "250");
    await cmd("QUIT", "221").catch(() => {});
    await socket.close().catch(() => {});
  }
}
