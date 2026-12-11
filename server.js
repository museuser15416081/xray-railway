const http = require('http');
const net = require('net');
const { WebSocketServer } = require('ws');

const UUID = process.env.UUID || '5e87dc9d-ba10-4cfc-a707-48db57ec9739';
const uuidBytes = Buffer.from(UUID.replace(/-/g, ''), 'hex');
const WS_PATH = process.env.WSPATH || '/ray';
const PORT = process.env.PORT || 3000;

const sessions = new Map();
function getSession(id) {
  let s = sessions.get(id);
  if (!s) {
    s = { id, downloadRes: null, conn: null, nextSeq: 0, pending: new Map(), headerParsed: false, version: 0, headSent: false, downloadBuffer: [], lastSeen: Date.now() };
    sessions.set(id, s);
  }
  s.lastSeen = Date.now();
  return s;
}
function flushDownload(s) {
  if (!s.downloadRes) return;
  for (const chunk of s.downloadBuffer) s.downloadRes.write(chunk);
  s.downloadBuffer = [];
}
function sendDownload(s, chunk) {
  if (!s.headSent) { chunk = Buffer.concat([Buffer.from([s.version, 0]), chunk]); s.headSent = true; }
  if (s.downloadRes) s.downloadRes.write(chunk); else s.downloadBuffer.push(chunk);
}
function processUpload(s, data) {
  if (!s.headerParsed) {
    if (data.length < 24) return;
    if (!data.subarray(1, 17).equals(uuidBytes)) { cleanupSession(s); return; }
    s.version = data[0];
    let p = 17;
    const optLen = data[p]; p += 1 + optLen;
    p += 1;
    const port = data.readUInt16BE(p); p += 2;
    const atyp = data[p]; p += 1;
    let host = '';
    if (atyp === 1) { host = Array.from(data.subarray(p, p + 4)).join('.'); p += 4; }
    else if (atyp === 2) { const len = data[p]; p += 1; host = data.subarray(p, p + len).toString(); p += len; }
    else if (atyp === 3) { const parts = []; for (let i = 0; i < 8; i++) parts.push(data.readUInt16BE(p + i * 2).toString(16)); host = parts.join(':'); p += 16; }
    else { cleanupSession(s); return; }
    s.headerParsed = true;
    s.conn = net.connect(port, host);
    s.conn.on('data', (chunk) => sendDownload(s, chunk));
    s.conn.on('end', () => cleanupSession(s));
    s.conn.on('error', () => cleanupSession(s));
    if (p < data.length) s.conn.write(data.subarray(p));
  } else if (s.conn) {
    s.conn.write(data);
  }
}
function cleanupSession(s) {
  if (s.conn) { try { s.conn.destroy(); } catch (e) {} s.conn = null; }
  if (s.downloadRes) { try { s.downloadRes.end(); } catch (e) {} s.downloadRes = null; }
  sessions.delete(s.id);
}
setInterval(() => { const now = Date.now(); for (const s of sessions.values()) if (now - s.lastSeen > 300000) cleanupSession(s); }, 60000).unref();

const server = http.createServer((req, res) => {
  let pathname = '/';
  try { pathname = new URL(req.url, 'http://x').pathname; } catch (e) {}
  // XHTTP packet-up: GET {WS_PATH}/{session} download, POST {WS_PATH}/{session}/{seq} upload
  if (pathname.startsWith(WS_PATH + '/')) {
    const parts = pathname.slice(WS_PATH.length + 1).split('/');
    const sessionId = parts[0];
    if (req.method === 'GET' && parts.length === 1 && sessionId) {
      const s = getSession(sessionId);
      res.writeHead(200, { 'Content-Type': 'application/octet-stream', 'Cache-Control': 'no-cache, no-store', 'X-Accel-Buffering': 'no' });
      if (res.flushHeaders) res.flushHeaders();
      s.downloadRes = res;
      flushDownload(s);
      req.on('close', () => { if (s.downloadRes === res) s.downloadRes = null; });
      return;
    }
    if (req.method === 'POST' && parts.length === 2 && sessionId) {
      const seq = parseInt(parts[1], 10);
      const chunks = [];
      req.on('data', (c) => chunks.push(c));
      req.on('end', () => {
        const s = getSession(sessionId);
        s.pending.set(seq, Buffer.concat(chunks));
        while (s.pending.has(s.nextSeq)) {
          const data = s.pending.get(s.nextSeq);
          s.pending.delete(s.nextSeq);
          s.nextSeq += 1;
          processUpload(s, data);
        }
        res.writeHead(200); res.end();
      });
      return;
    }
  }
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('ok');
});

const wss = new WebSocketServer({ noServer: true });
server.on('upgrade', (req, socket, head) => {
  let pathname = '/';
  try { pathname = new URL(req.url, 'http://x').pathname; } catch (e) {}
  if (pathname !== WS_PATH) { socket.destroy(); return; }
  wss.handleUpgrade(req, socket, head, (ws) => handleConn(ws));
});

function handleConn(ws) {
  let conn = null;
  ws.on('message', (msg) => {
    const data = Buffer.isBuffer(msg) ? msg : Buffer.from(msg);
    if (!conn) {
      try {
        if (data.length < 24) { ws.close(); return; }
        if (!data.subarray(1, 17).equals(uuidBytes)) { ws.close(); return; }
        let p = 17;
        const optLen = data[p]; p += 1 + optLen;
        p += 1; // command
        const port = data.readUInt16BE(p); p += 2;
        const atyp = data[p]; p += 1;
        let host = '';
        if (atyp === 1) { host = Array.from(data.subarray(p, p + 4)).join('.'); p += 4; }
        else if (atyp === 2) { const len = data[p]; p += 1; host = data.subarray(p, p + len).toString(); p += len; }
        else if (atyp === 3) { const parts = []; for (let i = 0; i < 8; i++) parts.push(data.readUInt16BE(p + i * 2).toString(16)); host = parts.join(':'); p += 16; }
        else { ws.close(); return; }
        conn = net.connect(port, host);
        let headSent = false;
        conn.on('data', (chunk) => {
          if (!headSent) { chunk = Buffer.concat([Buffer.from([data[0], 0]), chunk]); headSent = true; }
          if (ws.readyState === 1) ws.send(chunk);
        });
        conn.on('end', () => { try { ws.close(); } catch (e) {} });
        conn.on('error', () => { try { ws.close(); } catch (e) {} });
        if (p < data.length) conn.write(data.subarray(p));
      } catch (e) { try { ws.close(); } catch (err) {} }
    } else {
      conn.write(data);
    }
  });
  ws.on('close', () => { try { if (conn) conn.destroy(); } catch (e) {} });
  ws.on('error', () => { try { if (conn) conn.destroy(); } catch (e) {} });
}

server.listen(PORT, '0.0.0.0', () => console.log('listening on', PORT));
