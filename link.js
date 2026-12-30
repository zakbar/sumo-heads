/* Phone <-> big screen link. Two routes, same API:
   direct: WebRTC through PeerJS (fast, but some networks block it)
   relay:  encrypted messages through a public MQTT broker (slower, works across networks) */
(() => {
  const Q = new URLSearchParams(location.search), dev = Q.get('peer'), only = Q.get('only');
  const BROKERS = Q.get('relay') ? Q.get('relay').split(',') : ['wss://public:public@public.cloud.shiftr.io:443', 'wss://mqtt.eclipseprojects.io:443/mqtt', 'wss://broker.emqx.io:8084/mqtt', 'wss://broker.hivemq.com:8884/mqtt']; // the first two use port 443, which strict Wi-Fi allows
  const ICE = [{ urls: ['stun:stun.l.google.com:19302', 'stun:stun.cloudflare.com:3478'] }, { urls: ['turn:eu-0.turn.peerjs.com:3478', 'turn:us-0.turn.peerjs.com:3478'], username: 'peerjs', credential: 'peerjsp' }];
  const peerOpts = () => ({ ...(dev ? { host: dev.split(':')[0], port: +dev.split(':')[1], path: '/', secure: false } : {}), config: { iceServers: dev ? [] : ICE } });
  const b64 = b => btoa(String.fromCharCode(...b)).replace(/\+/g, '-').replace(/\//g, '_').replace(/=/g, '');
  const unb64 = s => Uint8Array.from(atob(s.replace(/-/g, '+').replace(/_/g, '/')), c => c.charCodeAt(0));
  const rand = n => b64(crypto.getRandomValues(new Uint8Array(n)));
  async function box(key) { // everything on the relay is locked with the key in the QR code
    const raw = unb64(key), k = await crypto.subtle.importKey('raw', raw, 'AES-GCM', false, ['encrypt', 'decrypt']), h = new Uint8Array(await crypto.subtle.digest('SHA-256', raw));
    return { topic: 'sumoheads/' + b64(h.slice(0, 12)),
      async lock(o) { const iv = crypto.getRandomValues(new Uint8Array(12)), c = new Uint8Array(await crypto.subtle.encrypt({ name: 'AES-GCM', iv }, k, new TextEncoder().encode(JSON.stringify(o)))), out = new Uint8Array(12 + c.length); out.set(iv); out.set(c, 12); return out; },
      async open(b) { return JSON.parse(new TextDecoder().decode(await crypto.subtle.decrypt({ name: 'AES-GCM', iv: b.slice(0, 12) }, k, b.slice(12)))); } };
  }
  const inOrder = () => { let p = Promise.resolve(); return f => p = p.then(f).catch(() => { }); };
  const broker = url => { const u = new URL(url), auth = u.username ? { username: u.username, password: u.password } : {}; u.username = u.password = ''; return window.mqtt.connect(u.href, { ...auth, clientId: 'sumo_' + rand(9).replace(/[-_]/g, 'x'), clean: true, keepalive: 20, reconnectPeriod: 3000, connectTimeout: 8000 }); };

  /* Big screen. on: { status(text), message(conn, m), close(conn), taken() } */
  function host({ code, key, on }) {
    let dead = false, peer = null, st = { direct: false, relay: 0 }; const clients = [], stop = [];
    const status = () => on.status({ ...st });
    const wrap = c => ({ kind: 'direct', get busy() { return (c.dataChannel?.bufferedAmount || 0) > 48e3; }, get open() { return c.open; }, send: m => c.send(m), close: () => c.close() });
    if (only !== 'relay' && window.Peer) (function dial() {
      if (dead) return; const p = peer = new window.Peer('sumoheads-' + code, peerOpts());
      p.on('open', () => { st.direct = true; status(); });
      p.on('connection', c => { const w = wrap(c); c.on('data', m => m?.t === 'probe' ? c.send(m) : on.message(w, m)); c.on('close', () => on.close(w)); });
      p.on('disconnected', () => { st.direct = false; status(); if (!p.destroyed) setTimeout(() => { if (!dead && p.disconnected && !p.destroyed) p.reconnect(); }, 2000); });
      p.on('error', e => { if (dead || p !== peer) return; if (e.type === 'unavailable-id') on.taken?.(); if (!p.open) { p.destroy(); setTimeout(dial, 3500); } });
    })();
    if (only !== 'direct' && window.mqtt && window.crypto?.subtle) box(key).then(bx => { if (dead) return; BROKERS.forEach(url => {
      const cl = broker(url), conns = new Map(), rx = inOrder(), all = inOrder(), group = o => all(async () => cl.publish(bx.topic + '/all', await bx.lock(o))); let up = false; clients.push(cl);
      cl.on('connect', () => cl.subscribe(bx.topic + '/h', e => { if (!e && !up) { up = true; st.relay++; status(); } }));
      cl.on('close', () => { if (up) { up = false; st.relay--; status(); } });
      cl.on('message', (_, b) => rx(async () => {
        const { i, m } = await bx.open(new Uint8Array(b)); if (typeof i !== 'string' || !/^[\w-]{6,40}$/.test(i)) return; let c = conns.get(i);
        if (!c) { if (conns.size > 60) return; const tx = inOrder(); c = { kind: 'relay', open: true, group, send: o => { if (c.open) tx(async () => cl.publish(bx.topic + '/' + i, await bx.lock(o))); }, close() { if (!c.open) return; c.send({ t: 'bye' }); c.open = false; conns.delete(i); on.close(c); } }; conns.set(i, c); }
        if (m.t === 'probe') c.send(m); else if (m.t === 'bye') { c.open = false; conns.delete(i); on.close(c); } else on.message(c, m);
      }));
    }); });
    return {
      cast(m, conns, droppable) { const g = new Set(); for (const c of conns) if (c.open) { if (c.group) g.add(c.group); else if (!(droppable && c.busy)) c.send(m); } g.forEach(f => f(m)); }, // one message for everyone on a relay
      stop() { dead = true; peer?.destroy(); clients.forEach(c => c.end(true)); } };
  }

  /* Phone. on: { open(kind), message(m), close(), status(text) } — picks whichever route answers first and moves to direct when it can */
  function phone({ code, key, on }) {
    let dead = false, best = null, peer = null, direct = null, missing = false, tries = 0; const clients = [], seen = { signal: false, relay: false };
    const use = c => { if (dead || best === c) return; const old = best; best = c; c.live = true; if (old) setTimeout(() => old.close(), 50); on.open(c.kind); };
    const lost = c => { if (best === c) { best = null; on.close(); } };
    const got = (c, m) => { if (m?.t === 'probe') { if (!best || (c.kind === 'direct' && best.kind === 'relay')) use(c); } else if (c === best) { if (m?.t === 'bye') lost(c); else on.message(m); } };
    if (only !== 'relay' && window.Peer) (function dial() {
      if (dead) return; const p = peer = new window.Peer(peerOpts()); let timer;
      const call = () => { if (dead || p !== peer || direct?.open) return; clearTimeout(timer); tries++; const c = p.connect('sumoheads-' + code, { reliable: true }), w = { kind: 'direct', get open() { return c.open; }, send: m => c.send(m), close: () => c.close() }; direct = c;
        c.on('open', () => { clearTimeout(timer); c.send({ t: 'probe' }); }); c.on('data', m => got(w, m)); c.on('close', () => { lost(w); if (c === direct) { direct = null; timer = setTimeout(call, 2500); } });
        timer = setTimeout(() => { if (!c.open && c === direct) { direct = null; c.close(); call(); } }, best ? 30000 : 10000); };
      p.on('open', () => { seen.signal = true; call(); });
      p.on('disconnected', () => setTimeout(() => { if (!dead && p.disconnected && !p.destroyed) p.reconnect(); }, 2500));
      p.on('error', e => { if (dead || p !== peer) return; if (e.type === 'peer-unavailable') { missing = true; direct = null; clearTimeout(timer); timer = setTimeout(call, 4000); } else if (!p.open) { p.destroy(); setTimeout(dial, 4000); } });
    })();
    const id = rand(9);
    if (only !== 'direct' && key && window.mqtt && window.crypto?.subtle) box(key).then(bx => { if (dead) return; BROKERS.forEach(url => {
      const cl = broker(url), rx = inOrder(), tx = inOrder(), c = { kind: 'relay', open: false, send: m => tx(async () => cl.publish(bx.topic + '/h', await bx.lock({ i: id, m }))), close() { c.send({ t: 'bye' }); } }; clients.push(cl);
      const probe = () => { if (!dead && c.open && !best) c.send({ t: 'probe' }); }; const iv = setInterval(() => dead ? clearInterval(iv) : probe(), 2000);
      cl.on('connect', () => cl.subscribe([bx.topic + '/' + id, bx.topic + '/all'], e => { if (!e) { c.open = seen.relay = true; probe(); } })); cl.on('close', () => { c.open = false; lost(c); });
      cl.on('message', (_, b) => rx(async () => got(c, await bx.open(new Uint8Array(b)))));
    }); });
    const t0 = Date.now(), ticker = setInterval(() => { if (dead) return clearInterval(ticker); if (best) return; const s = (Date.now() - t0) / 1000; if (s < 3) return;
      on.status(!seen.signal && !seen.relay ? (s > 9 ? 'offline' : 'wait') : missing || seen.relay ? 'missing' : s > 12 ? 'blocked' : 'wait'); }, 1000);
    return { get kind() { return best?.kind; }, get open() { return !!best?.open; }, send(m) { if (best?.open) best.send(m); }, drop() { const b = best; if (b) { lost(b); if (b.kind === 'direct') b.close(); } }, stop() { dead = true; peer?.destroy(); clients.forEach(c => c.end(true)); } };
  }
  window.SumoLink = { host, phone, newKey: () => rand(16) };
})();
