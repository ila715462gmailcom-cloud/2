const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const { Pool } = require('pg');

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: '*' },
  maxHttpBufferSize: 70 * 1024 * 1024,
  pingTimeout: 60000,
  pingInterval: 25000
});

app.use(express.static('public'));

const CREATOR_PASSWORD = 'creator2027';
const CLASS_PASSWORD = '4D2027';
const CREATORS = ['Илья', 'Маргарита Олеговна'];

const pool = new Pool({
  connectionString: process.env.DATABASE_URL,
  ssl: process.env.DATABASE_URL && process.env.DATABASE_URL.includes('sslmode=require')
    ? { rejectUnauthorized: false }
    : false
});

async function initDB() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS messages (
      id TEXT PRIMARY KEY,
      room TEXT NOT NULL,
      name TEXT NOT NULL,
      type TEXT DEFAULT 'text',
      text TEXT,
      data TEXT,
      reply_to TEXT,
      time BIGINT,
      reactions JSONB DEFAULT '{}'::jsonb
    );
  `);
  await pool.query(`
    CREATE TABLE IF NOT EXISTS private_messages (
      id TEXT PRIMARY KEY,
      from_name TEXT NOT NULL,
      to_name TEXT NOT NULL,
      text TEXT,
      time BIGINT
    );
  `);
  await pool.query(`
    CREATE TABLE IF NOT EXISTS users (
      name TEXT PRIMARY KEY,
      avatar TEXT,
      role TEXT DEFAULT 'user',
      blocked BOOLEAN DEFAULT FALSE
    );
  `);
  await pool.query(`ALTER TABLE users ADD COLUMN IF NOT EXISTS role TEXT DEFAULT 'user';`);
  await pool.query(`ALTER TABLE users ADD COLUMN IF NOT EXISTS blocked BOOLEAN DEFAULT FALSE;`);
  await pool.query(`ALTER TABLE users ADD COLUMN IF NOT EXISTS avatar TEXT;`);

  for (const c of CREATORS) {
    await pool.query(
      `INSERT INTO users (name, role, blocked) VALUES ($1, 'creator', FALSE)
       ON CONFLICT (name) DO UPDATE SET role='creator'`,
      [c]
    );
  }
}
initDB().catch(e => console.error('DB init error:', e));

let onlineUsers = new Map();

function broadcastOnline(room) {
  const names = [];
  onlineUsers.forEach(u => { if (u.room === room) names.push(u.name); });
  io.to(room).emit('online', [...new Set(names)]);
}

async function getUser(name) {
  const res = await pool.query('SELECT * FROM users WHERE name=$1', [name]);
  return res.rows[0] || null;
}

async function isAdminOrCreator(name) {
  const u = await getUser(name);
  return u && (u.role === 'creator' || u.role === 'admin');
}

io.on('connection', (socket) => {
  socket.on('join', async ({ name, room, password }) => {
    if (!name || !room) return;

    const user = await getUser(name);
    if (user && user.blocked) {
      socket.emit('authError', 'Вы заблокированы');
      return;
    }

    let role = 'user';
    if (password === CREATOR_PASSWORD) {
      if (!CREATORS.includes(name)) {
        socket.emit('authError', 'Пароль создателя не подходит для этого ника');
        return;
      }
      role = 'creator';
    } else if (password === CLASS_PASSWORD) {
      role = user && user.role === 'admin' ? 'admin' : 'user';
    } else {
      socket.emit('authError', 'Неверный пароль');
      return;
    }

    await pool.query(
      `INSERT INTO users (name, role) VALUES ($1, $2)
       ON CONFLICT (name) DO UPDATE SET role = EXCLUDED.role`,
      [name, role]
    );

    socket.username = name;
    socket.role = role;
    socket.room = room;
    onlineUsers.set(socket.id, { name, room, role });
    socket.join(room);

    const res = await pool.query(
      'SELECT * FROM messages WHERE room=$1 ORDER BY time ASC LIMIT 100',
      [room]
    );
    socket.emit('history', res.rows.map(r => ({
      id: r.id, name: r.name, type: r.type, text: r.text,
      data: r.data, replyTo: r.reply_to, time: Number(r.time),
      reactions: r.reactions || {}
    })));
    socket.emit('role', role);
    socket.to(room).emit('system', `${name} зашёл в чат`);
    broadcastOnline(room);
  });

  socket.on('message', async (msg) => {
    if (!socket.room || !socket.username || !msg) return;
    if (msg.type === 'text' && (!msg.text || !msg.text.trim())) return;

    const out = {
      id: Date.now() + '-' + Math.random().toString(36).slice(2, 8),
      name: socket.username,
      type: msg.type || 'text',
      text: (msg.text || '').trim().slice(0, 2000),
      data: msg.data || null,
      replyTo: msg.replyTo || null,
      time: Date.now(),
      reactions: {}
    };
    await pool.query(
      `INSERT INTO messages (id, room, name, type, text, data, reply_to, time, reactions)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`,
      [out.id, socket.room, out.name, out.type, out.text, out.data, out.replyTo, out.time, out.reactions]
    );
    io.to(socket.room).emit('message', out);
  });

  socket.on('privateMessage', async ({ to, text }) => {
    if (!socket.username || !to || !text) return;
    const out = {
      id: Date.now() + '-' + Math.random().toString(36).slice(2, 8),
      name: socket.username, to,
      text: text.trim().slice(0, 2000),
      time: Date.now()
    };
    await pool.query(
      `INSERT INTO private_messages (id, from_name, to_name, text, time)
       VALUES ($1,$2,$3,$4,$5)`,
      [out.id, out.name, out.to, out.text, out.time]
    );
    io.to([...onlineUsers.entries()]
      .filter(([_, u]) => u.name === to || u.name === socket.username)
      .map(([id]) => id))
      .emit('privateMessage', out);
  });

  socket.on('getPrivateHistory', async ({ with: other }) => {
    const res = await pool.query(
      `SELECT * FROM private_messages
       WHERE (from_name=$1 AND to_name=$2) OR (from_name=$2 AND to_name=$1)
       ORDER BY time ASC LIMIT 100`,
      [socket.username, other]
    );
    socket.emit('privateHistory', {
      with: other,
      messages: res.rows.map(r => ({
        id: r.id, name: r.from_name, text: r.text, time: Number(r.time)
      }))
    });
  });

  socket.on('typing', (isTyping) => {
    if (socket.room && socket.username) {
      socket.to(socket.room).emit('typing', { name: socket.username, isTyping });
    }
  });

  socket.on('switchRoom', async (room) => {
    if (!room) return;
    const old = socket.room;
    if (old) {
      socket.leave(old);
      socket.to(old).emit('system', `${socket.username} вышел`);
      onlineUsers.delete(socket.id);
      broadcastOnline(old);
    }
    socket.room = room;
    onlineUsers.set(socket.id, { name: socket.username, room, role: socket.role });
    socket.join(room);

    const res = await pool.query(
      'SELECT * FROM messages WHERE room=$1 ORDER BY time ASC LIMIT 100',
      [room]
    );
    socket.emit('history', res.rows.map(r => ({
      id: r.id, name: r.name, type: r.type, text: r.text,
      data: r.data, replyTo: r.reply_to, time: Number(r.time),
      reactions: r.reactions || {}
    })));
    socket.to(room).emit('system', `${socket.username} зашёл в чат`);
    broadcastOnline(room);
  });

  socket.on('react', async ({ msgId, emoji }) => {
    if (!socket.room) return;
    const res = await pool.query('SELECT reactions FROM messages WHERE id=$1', [msgId]);
    if (res.rows.length === 0) return;
    const reactions = res.rows[0].reactions || {};
    if (!reactions[emoji]) reactions[emoji] = [];
    const idx = reactions[emoji].indexOf(socket.username);
    if (idx >= 0) reactions[emoji].splice(idx, 1);
    else reactions[emoji].push(socket.username);
    if (reactions[emoji].length === 0) delete reactions[emoji];
    await pool.query('UPDATE messages SET reactions=$1 WHERE id=$2', [reactions, msgId]);

    const full = await pool.query('SELECT * FROM messages WHERE id=$1', [msgId]);
    const r = full.rows[0];
    io.to(socket.room).emit('messageUpdate', {
      id: r.id, name: r.name, type: r.type, text: r.text,
      data: r.data, replyTo: r.reply_to, time: Number(r.time),
      reactions: r.reactions || {}
    });
  });

  socket.on('setAvatar', async ({ name, avatar }) => {
    await pool.query(
      `INSERT INTO users (name, avatar) VALUES ($1,$2)
       ON CONFLICT (name) DO UPDATE SET avatar=$2`,
      [name, avatar]
    );
    io.emit('avatarUpdate', { name, avatar });
  });

  // ── Админ-события ──
  socket.on('admin:getUsers', async () => {
    if (!(await isAdminOrCreator(socket.username))) return;
    const res = await pool.query('SELECT name, role, blocked, avatar FROM users ORDER BY role DESC, name ASC');
    socket.emit('admin:users', res.rows);
  });

  socket.on('admin:setRole', async ({ name, role }) => {
    if (!(await isAdminOrCreator(socket.username))) return;
    if (role !== 'admin' && role !== 'user') return;
    await pool.query('UPDATE users SET role=$1 WHERE name=$2', [role, name]);
    io.emit('admin:updated');
  });

  socket.on('admin:block', async ({ name, blocked }) => {
    if (!(await isAdminOrCreator(socket.username))) return;
    await pool.query('UPDATE users SET blocked=$1 WHERE name=$2', [blocked, name]);
    if (blocked) {
      onlineUsers.forEach((u, sid) => {
        if (u.name === name) io.to(sid).emit('kicked', 'Вы заблокированы');
      });
    }
    io.emit('admin:updated');
  });

  socket.on('admin:kick', async ({ name }) => {
    if (!(await isAdminOrCreator(socket.username))) return;
    onlineUsers.forEach((u, sid) => {
      if (u.name === name) {
        io.to(sid).emit('kicked', 'Вас кикнули');
        io.sockets.sockets.get(sid)?.disconnect(true);
      }
    });
    io.emit('admin:updated');
  });

  socket.on('admin:deleteUser', async ({ name }) => {
    if (!(await isAdminOrCreator(socket.username))) return;
    if (CREATORS.includes(name)) return;
    await pool.query('DELETE FROM users WHERE name=$1', [name]);
    await pool.query('DELETE FROM messages WHERE name=$1', [name]);
    await pool.query('DELETE FROM private_messages WHERE from_name=$1 OR to_name=$1', [name]);
    io.emit('admin:updated');
  });

  socket.on('admin:clearRoom', async ({ room }) => {
    if (!(await isAdminOrCreator(socket.username))) return;
    await pool.query('DELETE FROM messages WHERE room=$1', [room]);
    io.to(room).emit('history', []);
    io.to(room).emit('system', '🧹 Комната очищена');
  });

  socket.on('admin:deleteMessage', async ({ id, room }) => {
    if (!(await isAdminOrCreator(socket.username))) return;
    await pool.query('DELETE FROM messages WHERE id=$1', [id]);
    io.to(room).emit('messageDelete', id);
  });

  socket.on('disconnect', () => {
    const room = socket.room;
    const name = socket.username;
    onlineUsers.delete(socket.id);
    if (room && name) {
      socket.to(room).emit('system', `${name} вышел`);
      broadcastOnline(room);
    }
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log('Чат 5.0 запущен на порту ' + PORT));
