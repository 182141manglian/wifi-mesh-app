/**
 * WiFi Comm — Merged Laptop GPO Hub Server (laptop-test.js)
 * Preserves full compatibility with LocalMeshPlugin.java + old laptop-test.js
 * Adds: Central Hub Relay, loop dedup, persistent peers, state replay,
 *       subnet-mask broadcast, scan guard, CLI commands, and safe static serving.
 * Zero external dependencies — pure Node.js built-ins.
 */

const http = require('http');
const fs = require('fs');
const path = require('path');
const net = require('net');
const dgram = require('dgram');
const os = require('os');
const crypto = require('crypto');
const readline = require('readline');

const WEB_PORT = 8080;
const UDP_PORT = 45454;
const TCP_PORT = 45455;
const DISCOVERY_INTERVAL_MS = 15000;
const HASH_DEDUP_TTL_MS = 2500;
const PKTID_DEDUP_TTL_MS = 30000;

let myDeviceId = 'laptop-' + Date.now();
let myName = 'Laptop GPO';
let udpSocket = null;
let tcpServer = null;
let presenceTimer = null;
let isScanning = false;

let sseClients = [];
// peers: ip -> { ip, name, deviceId, lastSeen }
const peers = {};
let latestTacticalPacket = null;

const seenHashes = new Map(); // sha1 -> timestamp
const seenPktIds = new Map(); // pktId -> timestamp

const WWW_DIR = path.resolve(__dirname, 'www');
const MIME_TYPES = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.jpeg': 'image/jpeg',
  '.svg': 'image/svg+xml',
  '.ico': 'image/x-icon',
  '.wav': 'audio/wav',
  '.mp3': 'audio/mpeg'
};

// --- IP & NETWORK HELPERS ---
function cleanIp(addr) {
  if (!addr) return '';
  const s = String(addr).trim();
  return s.startsWith('::ffff:') ? s.slice(7) : s;
}

function isValidIpv4(ip) {
  const parts = String(ip).split('.');
  if (parts.length !== 4) return false;
  return parts.every(p => /^\d+$/.test(p) && Number(p) >= 0 && Number(p) <= 255);
}

function isPrivateIp(ip) {
  if (ip.startsWith('192.168.') || ip.startsWith('10.')) return true;
  const parts = ip.split('.').map(Number);
  return parts[0] === 172 && parts[1] >= 16 && parts[1] <= 31;
}

function getSubnetBroadcast(ip, netmask) {
  if (!isValidIpv4(ip) || !isValidIpv4(netmask)) return null;
  const ipP = ip.split('.').map(Number);
  const maskP = netmask.split('.').map(Number);
  return ipP.map((o, i) => o | (~maskP[i] & 255)).join('.');
}

function getLocalNetworkInfo() {
  const wifiPrivate = [];
  const otherPrivate = [];
  const fallback = [];
  const allIps = new Set(['127.0.0.1']);
  const broadcasts = new Set(['255.255.255.255']);
  const ifaces = os.networkInterfaces();

  const virtualRe =
    /vethernet|virtual|vmware|vbox|virtualbox|hyper-v|wsl|docker|tun|tap|tailscale|zerotier|bluetooth|loopback|pseudo|teredo|isatap/i;
  const wifiRe = /wi-fi|wifi|wlan|wireless/i;

  for (const name of Object.keys(ifaces)) {
    const isVirtual = virtualRe.test(name);
    const isWifi = wifiRe.test(name);

    for (const info of ifaces[name] || []) {
      if (info.family !== 'IPv4' && info.family !== 4) continue;
      const ip = cleanIp(info.address);
      if (!ip) continue;

      allIps.add(ip);
      if (info.internal || ip.startsWith('169.254.')) continue;
      if (isVirtual) continue;

      const bcast = getSubnetBroadcast(ip, info.netmask);
      if (bcast) broadcasts.add(bcast);
      const parts = ip.split('.');
      if (parts.length === 4) broadcasts.add(`${parts[0]}.${parts[1]}.${parts[2]}.255`);

      if (isWifi && isPrivateIp(ip)) wifiPrivate.push(ip);
      else if (isPrivateIp(ip)) otherPrivate.push(ip);
      else fallback.push(ip);
    }
  }

  const list = [...new Set([...wifiPrivate, ...otherPrivate, ...fallback])];
  return {
    ips: list,
    primaryIp: list.length ? list[0] : '127.0.0.1',
    allIps,
    broadcasts: [...broadcasts]
  };
}

function getLocalIps() {
  return getLocalNetworkInfo().ips;
}

function getLocalIpAddress() {
  return getLocalNetworkInfo().primaryIp;
}

function buildHelloJson() {
  return JSON.stringify({
    __meshHello: true,
    deviceId: myDeviceId,
    name: myName,
    ip: getLocalIpAddress()
  });
}

// --- DEDUPLICATION (PREVENTS RELAY LOOPS) ---
function cleanupDedupMaps(now) {
  if (seenHashes.size > 250) {
    for (const [k, ts] of seenHashes) {
      if (now - ts > HASH_DEDUP_TTL_MS) seenHashes.delete(k);
    }
  }
  if (seenPktIds.size > 250) {
    for (const [k, ts] of seenPktIds) {
      if (now - ts > PKTID_DEDUP_TTL_MS) seenPktIds.delete(k);
    }
  }
}

function isDuplicatePacket(rawLine, parsedObj) {
  const now = Date.now();
  cleanupDedupMaps(now);

  if (parsedObj && parsedObj.pktId !== undefined && parsedObj.pktId !== null && parsedObj.pktId !== '') {
    const key = String(parsedObj.pktId);
    const prev = seenPktIds.get(key);
    if (prev && now - prev < PKTID_DEDUP_TTL_MS) return true;
    seenPktIds.set(key, now);
    return false;
  }

  const hash = crypto.createHash('sha1').update(rawLine).digest('hex');
  const prev = seenHashes.get(hash);
  if (prev && now - prev < HASH_DEDUP_TTL_MS) return true;
  seenHashes.set(hash, now);
  return false;
}

function markPacketSeen(rawLine, parsedObj) {
  const now = Date.now();
  cleanupDedupMaps(now);
  if (parsedObj && parsedObj.pktId !== undefined && parsedObj.pktId !== null && parsedObj.pktId !== '') {
    seenPktIds.set(String(parsedObj.pktId), now);
  }
  const hash = crypto.createHash('sha1').update(rawLine).digest('hex');
  seenHashes.set(hash, now);
}

// --- SSE & PEER REGISTRY ---
function emitEvent(eventName, data) {
  const msg = `event: ${eventName}\ndata: ${JSON.stringify(data)}\n\n`;
  sseClients = sseClients.filter(res => {
    try {
      res.write(msg);
      return true;
    } catch {
      return false;
    }
  });
}

function registerPeer(ip, name, deviceId) {
  const clean = cleanIp(ip);
  const netInfo = getLocalNetworkInfo();
  if (!isValidIpv4(clean) || netInfo.allIps.has(clean)) return false;

  const existing = peers[clean];
  const finalName =
    name && String(name).trim()
      ? String(name).trim()
      : existing && existing.name
        ? existing.name
        : clean;
  const finalDevId = deviceId || (existing ? existing.deviceId : '');

  const isNew = !existing;
  const changed = isNew || existing.name !== finalName || existing.deviceId !== finalDevId;

  peers[clean] = {
    ip: clean,
    name: finalName,
    deviceId: finalDevId,
    lastSeen: Date.now()
  };

  if (isNew) {
    console.log(`\n🟢 Peer Connected: ${finalName} (${clean})`);
  }
  if (changed) {
    emitEvent('peerFound', {
      __meshHello: true,
      ip: clean,
      name: finalName,
      deviceId: finalDevId
    });
  }
  return true;
}

// --- UDP LISTENER & BROADCAST ---
function sendUdpHelloTo(targetIps) {
  const data = Buffer.from(buildHelloJson(), 'utf8');
  const sendWithSock = (sock, closeAfter) => {
    let pending = targetIps.length;
    if (!pending) {
      if (closeAfter) {
        try { sock.close(); } catch {}
      }
      return;
    }
    for (const target of targetIps) {
      if (!isValidIpv4(target)) {
        pending--;
        continue;
      }
      sock.send(data, 0, data.length, UDP_PORT, target, () => {
        pending--;
        if (closeAfter && pending <= 0) {
          try { sock.close(); } catch {}
        }
      });
    }
  };

  if (udpSocket) {
    sendWithSock(udpSocket, false);
  } else {
    const temp = dgram.createSocket('udp4');
    temp.on('error', () => { try { temp.close(); } catch {} });
    temp.bind(() => {
      try { temp.setBroadcast(true); } catch {}
      sendWithSock(temp, true);
    });
  }
}

function broadcastPresence() {
  const netInfo = getLocalNetworkInfo();
  sendUdpHelloTo(netInfo.broadcasts);
}

function startUdpListener() {
  if (udpSocket) return;
  udpSocket = dgram.createSocket({ type: 'udp4', reuseAddr: true });

  udpSocket.on('error', err => {
    if (err.code === 'EADDRINUSE') {
      console.log(`❌ UDP Port ${UDP_PORT} pehle se chalu hai. Purana terminal band karein.`);
    } else {
      console.log('UDP error:', err.message);
    }
  });

  udpSocket.on('message', (buf, rinfo) => {
    try {
      const peer = JSON.parse(buf.toString('utf8'));
      const senderIp = cleanIp(rinfo.address);
      if (peer.deviceId && peer.deviceId === myDeviceId) return;
      if (registerPeer(senderIp, peer.name, peer.deviceId)) {
        // Reply directly so Android phone discovers Laptop immediately
        sendUdpHelloTo([senderIp]);
      }
    } catch {}
  });

  udpSocket.bind(UDP_PORT, '0.0.0.0', () => {
    try { udpSocket.setBroadcast(true); } catch {}
    console.log(`UDP listening on port ${UDP_PORT}`);
    broadcastPresence();
    if (!presenceTimer) {
      presenceTimer = setInterval(broadcastPresence, DISCOVERY_INTERVAL_MS);
    }
  });
}

// --- INCOMING TCP PACKET HANDLER + HUB RELAY ---
function handleIncomingTcpLine(line, senderIp, replySocket) {
  const trimmed = String(line || '').trim();
  if (!trimmed) return;

  let parsed = null;
  try {
    parsed = JSON.parse(trimmed);
  } catch {
    // Non-JSON payload: still forward straight to browser
    emitEvent('packetReceived', { senderIp, payload: trimmed });
    return;
  }

  if (parsed && parsed.__meshHello) {
    if (parsed.deviceId && parsed.deviceId === myDeviceId) return;
    registerPeer(senderIp, parsed.name, parsed.deviceId);
    if (replySocket && !replySocket.destroyed && replySocket.writable) {
      try { replySocket.write(buildHelloJson() + '\n', 'utf8'); } catch {}
    }
    return;
  }

  if (parsed && parsed.fromId && parsed.fromId === myDeviceId) return;
  if (isDuplicatePacket(trimmed, parsed)) return;

  registerPeer(senderIp, parsed && (parsed.fromName || parsed.name), parsed && parsed.fromId);

  if (parsed && parsed.type === 'tactical_sync' && parsed.state) {
    latestTacticalPacket = parsed;
    if (parsed.announce) {
      console.log(`\n🔊 [${peers[senderIp]?.name || senderIp}]: ${parsed.announce}`);
    }
  } else if (parsed && parsed.type === 'chat') {
    console.log(`\n📩 [${parsed.fromName || senderIp}]: ${parsed.text || '(media)'}`);
  }

  // 1. Forward to Laptop Browser (GPO UI)
  emitEvent('packetReceived', { senderIp, payload: trimmed });

  // 2. Central Hub Relay: forward to all OTHER connected Guns
  relayToOtherPeers(trimmed, senderIp);
}

function relayToOtherPeers(rawLine, excludeIp) {
  const ex = cleanIp(excludeIp);
  const netInfo = getLocalNetworkInfo();
  for (const ip of Object.keys(peers)) {
    if (ex && ip === ex) continue;
    if (netInfo.allIps.has(ip)) continue;
    sendTcpPacket(ip, rawLine).catch(() => {});
  }
}

// --- TCP SERVER ---
function startTcpServer() {
  if (tcpServer) return;
  tcpServer = net.createServer(socket => {
    socket.setTimeout(15000);
    let buffer = '';
    const senderIp = cleanIp(socket.remoteAddress);

    socket.on('data', chunk => {
      buffer += chunk.toString('utf8');
      if (buffer.length > 10 * 1024 * 1024) {
        buffer = '';
        socket.destroy();
        return;
      }

      let idx;
      while ((idx = buffer.indexOf('\n')) !== -1) {
        const line = buffer.slice(0, idx).trim();
        buffer = buffer.slice(idx + 1);
        if (line) handleIncomingTcpLine(line, senderIp, socket);
      }
    });

    socket.on('end', () => {
      const rem = buffer.trim();
      if (rem) handleIncomingTcpLine(rem, senderIp, null);
      buffer = '';
    });

    socket.on('error', () => {});
    socket.on('timeout', () => socket.destroy());
  });

  tcpServer.on('error', err => {
    if (err.code === 'EADDRINUSE') {
      console.log(`❌ TCP Port ${TCP_PORT} pehle se chalu hai. Purana terminal band karein.`);
    } else {
      console.log('TCP Server error:', err.message);
    }
  });

  tcpServer.listen(TCP_PORT, '0.0.0.0', () => {
    console.log(`TCP listening on port ${TCP_PORT}`);
  });
}

// --- TCP PROBE & SUBNET SCAN ---
function probeIp(targetIp, timeoutMs = 2000) {
  return new Promise((resolve, reject) => {
    const cleanTarget = cleanIp(targetIp);
    if (!isValidIpv4(cleanTarget)) return reject(new Error('Invalid IP address'));
    if (getLocalNetworkInfo().allIps.has(cleanTarget)) return reject(new Error('Same device IP'));

    const socket = new net.Socket();
    let buffer = '';
    let settled = false;

    const done = (err) => {
      if (settled) return;
      settled = true;
      socket.destroy();
      if (err) reject(new Error(err));
      else resolve();
    };

    socket.setTimeout(timeoutMs);
    socket.on('timeout', () => done('Connection timed out'));
    socket.on('error', e => done(e.message));

    socket.connect(TCP_PORT, cleanTarget, () => {
      socket.write(buildHelloJson() + '\n', 'utf8');
    });

    socket.on('data', chunk => {
      buffer += chunk.toString('utf8');
      const idx = buffer.indexOf('\n');
      if (idx !== -1) {
        const reply = buffer.slice(0, idx).trim();
        if (reply.includes('__meshHello')) {
          try {
            const peer = JSON.parse(reply);
            if (peer.deviceId && peer.deviceId !== myDeviceId) {
              registerPeer(cleanTarget, peer.name, peer.deviceId);
              return done(null);
            }
            return done('Same deviceId');
          } catch {}
        }
        return done('Invalid reply');
      }
    });
  });
}

async function runSubnetTcpScan() {
  if (isScanning) return;
  isScanning = true;
  try {
    const ips = getLocalIps();
    const scanned = new Set();
    for (const myIp of ips) {
      const prefix = myIp.substring(0, myIp.lastIndexOf('.') + 1);
      if (!prefix || scanned.has(prefix)) continue;
      scanned.add(prefix);

      const candidates = [];
      for (let i = 1; i <= 254; i++) {
        const ip = prefix + i;
        if (ip !== myIp) candidates.push(ip);
      }

      const batchSize = 32;
      for (let i = 0; i < candidates.length; i += batchSize) {
        const batch = candidates.slice(i, i + batchSize);
        await Promise.all(batch.map(ip => probeIp(ip, 500).catch(() => {})));
      }
    }
  } finally {
    isScanning = false;
  }
}

function sendTcpPacket(targetIp, payload) {
  return new Promise((resolve, reject) => {
    const cleanTarget = cleanIp(targetIp);
    const cleanPayload = String(payload).replace(/[\r\n]/g, '');
    const socket = new net.Socket();
    let settled = false;

    const done = (err) => {
      if (settled) return;
      settled = true;
      socket.destroy();
      if (err) reject(new Error(err));
      else resolve();
    };

    socket.setTimeout(5000);
    socket.on('timeout', () => done('Send timeout'));
    socket.on('error', e => done(e.message));

    socket.connect(TCP_PORT, cleanTarget, () => {
      socket.end(cleanPayload + '\n', 'utf8', () => {
        if (!settled) {
          settled = true;
          resolve();
        }
      });
    });
  });
}

// --- BROWSER SHIM (Injected automatically into www/index.html) ---
const BROWSER_BRIDGE_SCRIPT = `
<script>
(function() {
  const listeners = { peerFound: [], packetReceived: [] };
  const evSource = new EventSource('/api/events');
  evSource.addEventListener('peerFound', e => {
    try {
      const data = JSON.parse(e.data);
      listeners.peerFound.forEach(cb => cb(data));
    } catch {}
  });
  evSource.addEventListener('packetReceived', e => {
    try {
      const data = JSON.parse(e.data);
      listeners.packetReceived.forEach(cb => cb(data));
    } catch {}
  });

  async function apiPost(endpoint, body) {
    const res = await fetch('/api/' + endpoint, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body || {})
    });
    const data = await res.json();
    if (!res.ok) throw new Error(data.error || 'Request failed');
    return data;
  }

  window.Capacitor = {
    Plugins: {
      LocalMesh: {
        addListener(eventName, cb) {
          if (listeners[eventName]) listeners[eventName].push(cb);
          return { remove: () => {} };
        },
        startService: (opts) => apiPost('startService', opts),
        updateName: (opts) => apiPost('updateName', opts),
        scanPeers: () => apiPost('scanPeers', {}),
        connectManualIp: (opts) => apiPost('connectManualIp', opts),
        sendPacket: (opts) => apiPost('sendPacket', opts),
        speak: async ({ text }) => {
          if ('speechSynthesis' in window && text) {
            try {
              const u = new SpeechSynthesisUtterance(text);
              u.rate = 0.96;
              window.speechSynthesis.speak(u);
            } catch {}
          }
        }
      }
    }
  };
})();
</script>
`;

// --- HTTP SERVER ---
function readBody(req) {
  return new Promise((resolve, reject) => {
    let body = '';
    req.on('data', chunk => {
      body += chunk;
      if (body.length > 20 * 1024 * 1024) {
        req.destroy();
        reject(new Error('Payload too large'));
      }
    });
    req.on('end', () => {
      try { resolve(body ? JSON.parse(body) : {}); }
      catch { resolve({}); }
    });
    req.on('error', reject);
  });
}

function serveStaticFile(pathname, res) {
  const safePath = path.resolve(WWW_DIR, '.' + pathname);
  if (!safePath.startsWith(WWW_DIR)) {
    res.writeHead(403);
    return res.end('Forbidden');
  }
  fs.readFile(safePath, (err, data) => {
    if (err) {
      res.writeHead(404);
      return res.end('Not found');
    }
    const ext = path.extname(safePath).toLowerCase();
    res.writeHead(200, {
      'Content-Type': MIME_TYPES[ext] || 'application/octet-stream',
      'Cache-Control': 'no-store'
    });
    res.end(data);
  });
}

const server = http.createServer(async (req, res) => {
  const urlObj = new URL(req.url || '/', `http://localhost:${WEB_PORT}`);
  const pathname = urlObj.pathname;

  if (pathname === '/' || pathname === '/index.html') {
    const htmlPath = path.join(WWW_DIR, 'index.html');
    fs.readFile(htmlPath, 'utf8', (err, html) => {
      if (err) {
        res.writeHead(500, { 'Content-Type': 'text/plain' });
        return res.end('Error: www/index.html not found! Make sure laptop-test.js is in the main project folder.');
      }
      const injected = html.replace(/<head[^>]*>/i, (m) => m + BROWSER_BRIDGE_SCRIPT);
      res.writeHead(200, {
        'Content-Type': 'text/html; charset=utf-8',
        'Cache-Control': 'no-store'
      });
      res.end(injected);
    });
    return;
  }

  if (pathname === '/health' || pathname === '/api/info') {
    const netInfo = getLocalNetworkInfo();
    res.writeHead(200, { 'Content-Type': 'application/json' });
    return res.end(JSON.stringify({
      ok: true,
      ip: netInfo.primaryIp,
      allIps: netInfo.ips,
      deviceId: myDeviceId,
      name: myName,
      peers
    }));
  }

  if (pathname === '/api/events') {
    res.writeHead(200, {
      'Content-Type': 'text/event-stream; charset=utf-8',
      'Cache-Control': 'no-cache',
      'Connection': 'keep-alive'
    });
    res.write(':\n\n');

    // Replay currently known peers immediately on browser refresh
    for (const p of Object.values(peers)) {
      res.write(`event: peerFound\ndata: ${JSON.stringify({
        __meshHello: true,
        ip: p.ip,
        name: p.name,
        deviceId: p.deviceId
      })}\n\n`);
    }
    // Replay latest tactical state silently (no repeated voice alert on refresh)
    if (latestTacticalPacket) {
      const silentCopy = { ...latestTacticalPacket, announce: '' };
      res.write(`event: packetReceived\ndata: ${JSON.stringify({
        senderIp: getLocalIpAddress(),
        payload: JSON.stringify(silentCopy)
      })}\n\n`);
    }

    sseClients.push(res);
    req.on('close', () => {
      sseClients = sseClients.filter(c => c !== res);
    });
    return;
  }

  if (req.method === 'POST' && pathname.startsWith('/api/')) {
    const action = pathname.slice(5);
    try {
      const body = await readBody(req);
      if (action === 'startService') {
        if (body.deviceId) myDeviceId = body.deviceId;
        if (body.name) myName = body.name;
        startUdpListener();
        startTcpServer();
        broadcastPresence();
        runSubnetTcpScan();
        res.writeHead(200, { 'Content-Type': 'application/json' });
        return res.end(JSON.stringify({ ip: getLocalIpAddress() }));
      }
      if (action === 'updateName') {
        if (body.name) myName = body.name;
        broadcastPresence();
        runSubnetTcpScan();
        res.writeHead(200, { 'Content-Type': 'application/json' });
        return res.end(JSON.stringify({ ok: true }));
      }
      if (action === 'scanPeers') {
        broadcastPresence();
        runSubnetTcpScan();
        res.writeHead(200, { 'Content-Type': 'application/json' });
        return res.end(JSON.stringify({ ip: getLocalIpAddress() }));
      }
      if (action === 'connectManualIp') {
        await probeIp(String(body.ip || '').trim(), 2500);
        res.writeHead(200, { 'Content-Type': 'application/json' });
        return res.end(JSON.stringify({ ok: true }));
      }
      if (action === 'sendPacket') {
        const raw = String(body.payload || '');
        try {
          const parsed = JSON.parse(raw);
          markPacketSeen(raw, parsed);
          if (parsed && parsed.type === 'tactical_sync' && parsed.state) {
            latestTacticalPacket = parsed;
            if (parsed.announce) {
              console.log(`\n📤 [Laptop -> ${body.ip}]: ${parsed.announce}`);
            }
          }
        } catch {}
        await sendTcpPacket(body.ip, raw);
        res.writeHead(200, { 'Content-Type': 'application/json' });
        return res.end(JSON.stringify({ ok: true }));
      }
      res.writeHead(404, { 'Content-Type': 'application/json' });
      return res.end(JSON.stringify({ error: 'Unknown action' }));
    } catch (e) {
      res.writeHead(400, { 'Content-Type': 'application/json' });
      return res.end(JSON.stringify({ error: e.message }));
    }
  }

  serveStaticFile(pathname, res);
});

server.on('error', err => {
  if (err.code === 'EADDRINUSE') {
    console.log(`❌ Web Port ${WEB_PORT} pehle se chalu hai. Purana node terminal band karein (Ctrl+C).`);
  } else {
    console.log('HTTP Server error:', err.message);
  }
});

// Start UDP/TCP right away so CLI & phones work even before opening browser
startUdpListener();
startTcpServer();

server.listen(WEB_PORT, '127.0.0.1', () => {
  const netInfo = getLocalNetworkInfo();
  console.log('====================================================');
  console.log(' WiFi Comm — Merged Laptop GPO Hub Ready!');
  console.log(` Open in Browser : http://localhost:${WEB_PORT}`);
  console.log(` Primary IP      : ${netInfo.primaryIp}`);
  if (netInfo.ips.length > 1) {
    console.log(` All Real IPs    : ${netInfo.ips.join(', ')}`);
  }
  console.log(` Ports           : Web 8080 | UDP ${UDP_PORT} | TCP ${TCP_PORT}`);
  console.log(' Commands        : /scan | /peers | /ip | /connect <IP> | /help');
  console.log(' (Ya seedha message likhkar Enter dabayein — All Guns Chat)');
  console.log('====================================================');
});

// --- TERMINAL QUICK COMMANDS ---
const rl = readline.createInterface({ input: process.stdin, output: process.stdout });
rl.on('line', async line => {
  const input = line.trim();
  if (!input) return;

  if (input === '/scan') {
    broadcastPresence();
    runSubnetTcpScan();
    console.log('🔍 UDP + Subnet TCP scan shuru...');
    return;
  }
  if (input === '/ip') {
    const info = getLocalNetworkInfo();
    console.log(`📡 Primary IP : ${info.primaryIp}`);
    console.log(`🌐 Real IPs   : ${info.ips.join(', ') || 'none'}`);
    console.log(`📣 Broadcasts : ${info.broadcasts.join(', ')}`);
    return;
  }
  if (input === '/peers') {
    const list = Object.values(peers);
    if (!list.length) console.log('ℹ️ Abhi koi phone connected nahi hai.');
    else list.forEach(p => console.log(`   🟢 ${p.name} (${p.ip})`));
    return;
  }
  if (input.startsWith('/connect ')) {
    const ip = input.slice(9).trim();
    try {
      await probeIp(ip, 2500);
      console.log(`✅ Connected to ${ip}`);
    } catch (e) {
      console.log(`❌ Connect fail (${ip}): ${e.message}`);
    }
    return;
  }
  if (input === '/help') {
    console.log('Commands: /scan | /peers | /ip | /connect <IP> | /help');
    return;
  }

  // Send plain text as tactical chat to all phones + Laptop browser
  const pkt = {
    type: 'chat',
    pktId: 'lap_' + Date.now(),
    groupId: null,
    msgId: Date.now(),
    kind: 'text',
    text: input,
    media: '',
    fromId: myDeviceId,
    fromName: myName
  };
  const raw = JSON.stringify(pkt);
  markPacketSeen(raw, pkt);
  emitEvent('packetReceived', { senderIp: getLocalIpAddress(), payload: raw });
  relayToOtherPeers(raw, null);
  console.log(`📤 Sent to ${Object.keys(peers).length} peer(s): "${input}"`);
});