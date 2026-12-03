'use strict';

const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.PORT || 8787);
const HOST = process.env.HOST || '0.0.0.0';
const MAX_ROOMS = Number(process.env.MAX_ROOMS || 200);

/**
 * Construit la liste des serveurs ICE (STUN par défaut + TURN optionnel via variables d'environnement).
 * Sur Render / Railway, ajoutez simplement TURN_URLS, TURN_USERNAME et TURN_CREDENTIAL
 * pour garantir la traversée des réseaux 4G/5G à NAT symétrique strict sans recompiler l'app.
 */
function buildIceServers() {
  const servers = [
    { urls: 'stun:stun.l.google.com:19302' },
    { urls: 'stun:stun1.l.google.com:19302' },
    { urls: 'stun:stun.cloudflare.com:3478' }
  ];

  const turnUrls = (process.env.TURN_URLS || '')
    .split(',')
    .map((u) => u.trim())
    .filter(Boolean);

  if (turnUrls.length > 0 && process.env.TURN_USERNAME && process.env.TURN_CREDENTIAL) {
    servers.push({
      urls: turnUrls,
      username: process.env.TURN_USERNAME,
      credential: process.env.TURN_CREDENTIAL
    });
  }

  return servers;
}

const rooms = new Map(); // roomId -> { passcode, sender: ws|null, receiver: ws|null, createdAt }

function send(ws, payload) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(payload));
  }
}

function leaveRoom(ws) {
  const { roomId, role } = ws.meta || {};
  if (!roomId || !role) return;

  const room = rooms.get(roomId);
  if (room && room[role] === ws) {
    room[role] = null;
    const otherRole = role === 'sender' ? 'receiver' : 'sender';
    const otherPeer = room[otherRole];
    if (otherPeer && otherPeer.readyState === WebSocket.OPEN) {
      send(otherPeer, { type: 'peer-left', role });
    }
    if (!room.sender && !room.receiver) {
      rooms.delete(roomId);
    }
  }
  ws.meta = { roomId: null, role: null, peerName: '' };
}

function handleJoin(ws, msg) {
  const roomId = String(msg.roomId || '').trim().toUpperCase();
  const role = msg.role === 'sender' || msg.role === 'receiver' ? msg.role : null;
  const passcode = String(msg.passcode || '').trim();
  const peerName = String(msg.peerName || (role === 'sender' ? 'Émetteur' : 'Récepteur')).slice(0, 40);

  if (!roomId || roomId.length < 2 || roomId.length > 48) {
    send(ws, { type: 'error', message: 'Code de session invalide (2 à 48 caractères).' });
    return;
  }
  if (!role) {
    send(ws, { type: 'error', message: 'Rôle invalide (sender ou receiver requis).' });
    return;
  }

  if (ws.meta.roomId) {
    leaveRoom(ws);
  }

  let room = rooms.get(roomId);
  if (!room) {
    if (rooms.size >= MAX_ROOMS) {
      send(ws, { type: 'error', message: 'Nombre maximum de sessions simultanées atteint.' });
      return;
    }
    room = { passcode, sender: null, receiver: null, createdAt: Date.now() };
    rooms.set(roomId, room);
  } else if (room.passcode && room.passcode !== passcode) {
    send(ws, { type: 'error', message: 'Mot de passe de session incorrect.' });
    return;
  }

  if (room[role] && room[role].readyState === WebSocket.OPEN) {
    send(ws, {
      type: 'error',
      message:
        role === 'sender'
          ? 'Un émetteur est déjà connecté dans cette session.'
          : 'Un récepteur est déjà connecté dans cette session.'
    });
    return;
  }

  room[role] = ws;
  ws.meta = { roomId, role, peerName };

  const otherRole = role === 'sender' ? 'receiver' : 'sender';
  const otherPeer = room[otherRole];
  const peerPresent = Boolean(otherPeer && otherPeer.readyState === WebSocket.OPEN);

  send(ws, {
    type: 'joined',
    roomId,
    role,
    peerPresent,
    peerName: peerPresent ? otherPeer.meta.peerName : null,
    iceServers: buildIceServers()
  });

  if (peerPresent) {
    send(otherPeer, {
      type: 'peer-joined',
      role,
      peerName
    });
  }
}

function relayToPeer(ws, msg) {
  const { roomId, role } = ws.meta || {};
  if (!roomId || !role) {
    send(ws, { type: 'error', message: 'Non connecté à une session.' });
    return;
  }
  const room = rooms.get(roomId);
  if (!room) return;

  const otherRole = role === 'sender' ? 'receiver' : 'sender';
  const target = room[otherRole];
  if (target && target.readyState === WebSocket.OPEN) {
    send(target, { ...msg, fromRole: role });
  }
}

const server = http.createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');

  if (req.method === 'OPTIONS') {
    res.writeHead(204);
    res.end();
    return;
  }

  const turnConfigured = Boolean(process.env.TURN_URLS && process.env.TURN_USERNAME && process.env.TURN_CREDENTIAL);

  if (req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(
      JSON.stringify({
        status: 'ok',
        service: 'alfaradio-direct-signaling',
        rooms: rooms.size,
        turnConfigured,
        uptimeSec: Math.round(process.uptime())
      })
    );
    return;
  }

  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('ALFARADIO DIRECT — Serveur de signalisation WebSocket opérationnel.\n');
});

const wss = new WebSocketServer({ server });

wss.on('connection', (ws) => {
  ws.meta = { roomId: null, role: null, peerName: '' };
  ws.isAlive = true;

  ws.on('pong', () => {
    ws.isAlive = true;
  });

  ws.on('message', (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      send(ws, { type: 'error', message: 'Message JSON invalide.' });
      return;
    }

    switch (msg.type) {
      case 'join':
        handleJoin(ws, msg);
        break;
      case 'leave':
        leaveRoom(ws);
        break;
      case 'offer':
      case 'answer':
      case 'ice-candidate':
      case 'stream-config':
        relayToPeer(ws, msg);
        break;
      case 'ping':
        send(ws, { type: 'pong', ts: msg.ts || Date.now() });
        break;
      default:
        send(ws, { type: 'error', message: `Type inconnu: ${msg.type}` });
    }
  });

  ws.on('close', () => leaveRoom(ws));
  ws.on('error', () => leaveRoom(ws));
});

const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      leaveRoom(ws);
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, 20000);

server.listen(PORT, HOST, () => {
  console.log(`[ALFARADIO DIRECT Cloud] Signalisation prête sur ws://${HOST}:${PORT}`);
  console.log(`[ALFARADIO DIRECT Cloud] Health check : http://${HOST}:${PORT}/health`);
});

function shutdown() {
  clearInterval(heartbeat);
  for (const ws of wss.clients) {
    try {
      ws.close(1001, 'Server restarting');
    } catch {
      // ignore
    }
  }
  wss.close(() => {
    server.close(() => process.exit(0));
  });
}

process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
