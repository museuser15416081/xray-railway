const http = require('http');
const net = require('net');
const { WebSocketServer } = require('ws');

const UUID = process.env.UUID || '5e87dc9d-ba10-4cfc-a707-48db57ec9739';
const uuidBytes = Buffer.from(UUID.replace(/-/g, ''), 'hex');
const WS_PATH = process.env.WSPATH || '/ray';
const PORT = process.env.PORT || 3000;

const server = http.createServer((req, res) => {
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
