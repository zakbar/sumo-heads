/* Connects phones without accounts or a server of our own.
   Every phone sends its small "presence" object through free public MQTT relays. Several relays are used at
   once, so one going down doesn't stop the party. Everything is encrypted (AES-GCM) with a key made from
   the code after # in the link. That part of a link is never sent to any website, so the relays only see noise. */
(() => {
  const RELAYS = ['wss://broker.emqx.io:8084/mqtt', 'wss://broker.hivemq.com:8884/mqtt', 'wss://mqtt.eclipseprojects.io:443/mqtt', 'wss://public:public@public.cloud.shiftr.io:443'], // the last two use port 443, which strict Wi-Fi allows
    LOCAL = /^(localhost|127\.0\.0\.1)$/.test(location.hostname), test = LOCAL && new URLSearchParams(location.search).get('relays');
  const relays = window.partyRelays = test ? test.split(',') : RELAYS, AB = 'abcdefghijkmnpqrstuvwxyz23456789', rand = n => [...crypto.getRandomValues(new Uint8Array(n))].map(b => AB[b % 32]).join('');
  const good = c => /^[a-z0-9]{12,24}$/.test(c), KEY = 'hot-potato-party'; let code = location.hash.slice(1);
  if (!good(code)) { try { const s = JSON.parse(localStorage.getItem(KEY)); if (s && Date.now() - s.t < 12 * 3600e3 && good(s.c)) code = s.c; } catch { } }
  if (!good(code)) code = rand(14); history.replaceState(null, '', '#' + code); try { localStorage.setItem(KEY, JSON.stringify({ c: code, t: Date.now() })); } catch { }
  addEventListener('hashchange', () => { if (good(location.hash.slice(1)) && location.hash.slice(1) !== code) location.reload(); });
  window.partyLink = () => location.origin + location.pathname + '#' + code;

  window.partyConnect = (u, o) => { const l = new URL(u), a = l.username ? { username: l.username, password: l.password } : {}; l.username = l.password = ''; return mqtt.connect(l.href, { ...o, ...a }); };
  const enc = new TextEncoder(), dec = new TextDecoder(), sha = async s => new Uint8Array(await crypto.subtle.digest('SHA-256', enc.encode(s)));
  async function connect() {
    const topic = 'hpb1/' + [...(await sha('topic:' + code)).slice(0, 12)].map(b => b.toString(16).padStart(2, '0')).join(''), key = await crypto.subtle.importKey('raw', await sha('key:' + code), 'AES-GCM', false, ['encrypt', 'decrypt']);
    const peer = rand(12), me = {}, peers = new Map(), onP = [], onC = []; let seq = Date.now(), sent = 0, timer = 0, up = false, busy = false, again = false;
    const list = () => [{ peer, presence: me, updatedAt: Date.now(), sameTab: true, isMe: true, kind: 'viewer', by: null, guest: false }, ...[...peers.entries()].map(([id, p]) => ({ peer: id, presence: p.d, updatedAt: p.at, sameTab: false, isMe: false, kind: 'viewer', by: null, guest: true }))];
    const tell = () => onP.forEach(f => f({ peers: list() }));
    const clients = relays.map(u => { const c = partyConnect(u, { clientId: 'hpb_' + rand(16), clean: true, keepalive: 20, reconnectPeriod: 1500, connectTimeout: 8000, queueQoSZero: false, resubscribe: true }); c.on('connect', () => c.subscribe(topic, { qos: 0 }, () => { state(); send(); })); c.on('close', state); c.on('error', () => { }); c.on('message', (t, m) => hear(m)); return c; });
    function state() { const now = clients.some(c => c.connected); if (now !== up) { up = now; onC.forEach(f => f(up)); } }
    async function hear(m) {
      try {
        if (m.length < 30 || m.length > 9000) return; const b = new Uint8Array(m), j = JSON.parse(dec.decode(await crypto.subtle.decrypt({ name: 'AES-GCM', iv: b.slice(0, 12) }, key, b.slice(12)))); if (j.p === peer || typeof j.p !== 'string' || !Number.isFinite(j.s)) return;
        const o = peers.get(j.p); if (o && o.s >= j.s || gone.get(j.p) >= j.s) return; if (j.x) { peers.delete(j.p); gone.set(j.p, j.s); } else if (j.d && typeof j.d === 'object' && (o || peers.size < 40)) peers.set(j.p, { s: j.s, d: Object.freeze(j.d), at: Date.now() }); tell();
      } catch { } // not ours
    }
    const gone = new Map();
    async function pack(o) { const iv = crypto.getRandomValues(new Uint8Array(12)), d = new Uint8Array(await crypto.subtle.encrypt({ name: 'AES-GCM', iv }, key, enc.encode(JSON.stringify(o)))), out = new Uint8Array(12 + d.length); out.set(iv); out.set(d, 12); return out; }
    async function send() { // always the whole latest state, at most ~16 a second
      if (busy) { again = true; return; } clearTimeout(timer); const w = 60 - (Date.now() - sent); if (w > 0) { timer = setTimeout(send, w); return; }
      busy = true; sent = Date.now(); try { const m = await pack({ p: peer, s: ++seq, d: me }); clients.forEach(c => { if (c.connected) c.publish(topic, m, { qos: 0 }); }); } catch { } busy = false; if (again) { again = false; send(); }
    }
    let bye = null; const readyBye = async () => { bye = await pack({ p: peer, s: Number.MAX_SAFE_INTEGER, x: 1 }); }; readyBye();
    addEventListener('pagehide', e => { if (!e.persisted && bye && !me.cam) clients.forEach(c => { if (c.connected) c.publish(topic, bye); }); });
    setInterval(() => { const t = Date.now(); let ch = false; peers.forEach((p, id) => { if (t - p.at > 60000) { peers.delete(id); ch = true; } }); if (ch) tell(); }, 5000);
    return {
      peers: list, connected: () => up,
      presence: async p => { for (const k in p) p[k] === null ? delete me[k] : me[k] = p[k]; send(); },
      onPeers: f => { onP.push(f); setTimeout(tell, 0); return () => onP.splice(onP.indexOf(f), 1); },
      onConnection: f => { onC.push(f); setTimeout(() => f(up), 0); return () => onC.splice(onC.indexOf(f), 1); }
    };
  }
  let room; window.partyRoom = () => room ||= connect();
})();
