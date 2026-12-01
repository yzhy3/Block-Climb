const express = require('express');
const http = require('http');
const path = require('path');
const { Server } = require('socket.io');
const { WebcastPushConnection } = require('tiktok-live-connector');

const app = express();
const server = http.createServer(app);
const io = new Server(server);

app.use(express.static(path.join(__dirname, 'public')));

// Una conexión de TikTok por cada socket del navegador
const sessions = new Map();

// 1-9 monedas -> bloque dorado | 10-49 -> lluvia de TNT | 50+ -> Creeper
function classifyGift(coins) {
  if (coins >= 50) return 'creeper';
  if (coins >= 10) return 'tnt';
  return 'gold';
}

io.on('connection', (socket) => {
  const stop = () => {
    const conn = sessions.get(socket.id);
    if (conn) {
      conn.stopped = true;
      try { conn.disconnect(); } catch (e) { /* ignorar */ }
      sessions.delete(socket.id);
    }
  };

  socket.on('connect-tiktok', async (raw) => {
    const username = String(raw || '').trim().replace(/^@/, '');
    if (!/^[A-Za-z0-9._]{2,40}$/.test(username)) {
      return socket.emit('status', { ok: false, msg: 'Usuario de TikTok no válido' });
    }

    stop(); // cierra cualquier conexión anterior de este socket

    const conn = new WebcastPushConnection(username);
    conn.stopped = false;
    sessions.set(socket.id, conn);

    const lastLike = new Map(); // anti-spam de likes por usuario

    const send = (type, d, coins = 0) => {
      if (conn.stopped) return;
      socket.emit('action', {
        type,
        name: d.nickname || d.uniqueId || 'Anónimo',
        user: d.uniqueId || '',
        avatar: d.profilePictureUrl || null,
        coins,
        gift: d.giftName || null
      });
    };

    // Comentarios -> bloque normal
    conn.on('chat', (d) => send('block', d));

    // Likes -> bloque normal (máx. 1 cada 1.5 s por usuario)
    conn.on('like', (d) => {
      const now = Date.now();
      if (now - (lastLike.get(d.uniqueId) || 0) < 1500) return;
      lastLike.set(d.uniqueId, now);
      send('block', d);
    });

    // Regalos -> se clasifican por el total de monedas
    conn.on('gift', (d) => {
      // Los regalos con racha (giftType 1) se procesan solo al terminar la racha
      if (d.giftType === 1 && !d.repeatEnd) return;
      const coins = (d.diamondCount || 0) * (d.repeatCount || 1);
      send(classifyGift(coins), d, coins);
    });

    conn.on('streamEnd', () => {
      if (!conn.stopped) socket.emit('status', { ok: false, msg: 'El directo ha terminado' });
    });

    conn.on('disconnected', () => {
      if (!conn.stopped) socket.emit('status', { ok: false, msg: 'Desconectado de TikTok' });
    });

    try {
      const state = await conn.connect();
      socket.emit('status', { ok: true, msg: 'Conectado a @' + username, roomId: state.roomId, user: username });
      console.log(`[OK] ${socket.id} conectado al directo de @${username}`);
    } catch (err) {
      sessions.delete(socket.id);
      console.error(`[ERROR] @${username}:`, err.message || err);
      socket.emit('status', { ok: false, msg: 'No se pudo conectar: ' + (err.message || err) });
    }
  });

  socket.on('disconnect', stop);
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`Block Climb listo en http://localhost:${PORT}`);
});
