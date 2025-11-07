/**
 * server.js
 * Robust backend for realtime notifications + email sending
 * - Express static server for public/
 * - Socket.IO for real-time browser notifications
 * - Nodemailer for sending email via SMTP (GMAIL app password recommended)
 * - SQLite persistence (notifications queue & history)
 * - Basic rate limiting, helmet for security, winston logging
 *
 * Save to project root as server.js
 */

require('dotenv').config();
const fs = require('fs');
const path = require('path');
const express = require('express');
const http = require('http');
const helmet = require('helmet');
const cors = require('cors');
const nodemailer = require('nodemailer');
const { Server } = require('socket.io');
const sqlite3 = require('sqlite3').verbose();
const rateLimit = require('express-rate-limit');
const winston = require('winston');

const app = express();
const server = http.createServer(app);
const io = new Server(server);

// -------- logging (winston) --------
const LOG_DIR = path.join(__dirname, 'logs');
if (!fs.existsSync(LOG_DIR)) fs.mkdirSync(LOG_DIR);
const logger = winston.createLogger({
  level: 'info',
  format: winston.format.combine(
    winston.format.timestamp(),
    winston.format.printf(({ timestamp, level, message }) => `${timestamp} ${level.toUpperCase()}: ${message}`)
  ),
  transports: [
    new winston.transports.File({ filename: path.join(LOG_DIR, 'app.log') }),
    new winston.transports.Console()
  ]
});

// -------- middleware --------
app.use(helmet());
app.use(cors());
app.use(express.json({ limit: '1mb' }));
app.use(express.urlencoded({ extended: true }));
app.use(express.static(path.join(__dirname, 'public')));

// simple rate limiter
const limiter = rateLimit({
  windowMs: 60 * 1000, // 1 minute
  max: 40,
  standardHeaders: true,
  legacyHeaders: false
});
app.use(limiter);

// -------- sqlite setup --------
const DB_PATH = process.env.DB_PATH || path.join(__dirname, 'data.sqlite3');
const db = new sqlite3.Database(DB_PATH, (err) => {
  if (err) {
    logger.error('SQLite open error: ' + err.message);
    process.exit(1);
  } else {
    logger.info('SQLite DB opened at: ' + DB_PATH);
  }
});
db.serialize(() => {
  db.run(`CREATE TABLE IF NOT EXISTS notifications (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    title TEXT,
    message TEXT,
    recipient TEXT,
    status TEXT DEFAULT 'pending',
    created_at TEXT DEFAULT CURRENT_TIMESTAMP
  )`);
});

// -------- nodemailer transporter with TLS fallback --------
let transporter = null;
function createTransporter() {
  if (transporter) return transporter;
  if (!process.env.SMTP_HOST || !process.env.SMTP_USER || !process.env.SMTP_PASS) {
    logger.warn('SMTP environment variables are missing. Emails will not be sent until configured.');
    return null;
  }

  const securePort = Number(process.env.SMTP_PORT) === 465;
  transporter = nodemailer.createTransport({
    host: process.env.SMTP_HOST,
    port: Number(process.env.SMTP_PORT || (securePort ? 465 : 587)),
    secure: securePort,
    auth: {
      user: process.env.SMTP_USER,
      pass: process.env.SMTP_PASS
    },
    tls: { rejectUnauthorized: false } // local dev friendly; safe for test only
  });

  transporter.verify((err) => {
    if (err) logger.error('SMTP verify error: ' + err.message);
    else logger.info('SMTP transporter verified and ready');
  });

  return transporter;
}

async function sendEmailNow({ to, subject, text, html }) {
  const t = createTransporter();
  if (!t) throw new Error('SMTP transporter not configured');
  const info = await t.sendMail({
    from: process.env.FROM_EMAIL || process.env.SMTP_USER,
    to,
    subject,
    text,
    html
  });
  logger.info(`Email queued by nodemailer: messageId=${info.messageId} to=${to}`);
  return info;
}

// -------- queue processor: tries pending notifications from DB --------
async function processPendingQueue() {
  db.all(`SELECT id, title, message, recipient, status FROM notifications WHERE status != 'sent' ORDER BY created_at ASC LIMIT 50`, [], async (err, rows) => {
    if (err) {
      logger.error('Queue read error: ' + err.message);
      return;
    }
    for (const r of rows) {
      try {
        logger.info(`Attempting send id=${r.id} to=${r.recipient}`);
        await sendEmailNow({
          to: r.recipient,
          subject: r.title || 'Notification',
          text: r.message || '',
          html: `<div><h3>${r.title}</h3><p>${r.message}</p><hr><small>Sent at ${new Date().toLocaleString()}</small></div>`
        });
        db.run(`UPDATE notifications SET status='sent' WHERE id=?`, [r.id]);
        io.emit('notification', { title: r.title, message: r.message, time: new Date().toISOString() });
        logger.info(`Sent & updated DB id=${r.id}`);
      } catch (e) {
        logger.warn(`Send failed id=${r.id}: ${e.message}`);
        // keep status pending to retry later
      }
    }
  });
}
// run periodically
setInterval(processPendingQueue, 60 * 1000);
processPendingQueue();

// -------- routes --------
app.get('/health', (req, res) => res.json({ ok: true }));

// admin: list recent notifications
app.get('/notifications', (req, res) => {
  db.all(`SELECT id, title, message, recipient, status, created_at FROM notifications ORDER BY created_at DESC LIMIT 200`, [], (err, rows) => {
    if (err) return res.status(500).json({ ok: false, error: err.message });
    res.json({ ok: true, notifications: rows });
  });
});

// admin: delete notification
app.delete('/notifications/:id', (req, res) => {
  const id = Number(req.params.id);
  db.run(`DELETE FROM notifications WHERE id = ?`, [id], function(err) {
    if (err) return res.status(500).json({ ok: false, error: err.message });
    res.json({ ok: true, deleted: this.changes });
  });
});

// main notify endpoint
app.post('/notify', (req, res) => {
  try {
    const { title = 'Notification', message = '', recipientEmail } = req.body;
    if (!recipientEmail) return res.status(400).json({ ok: false, error: 'recipientEmail is required' });

    logger.info(`Incoming notify request to=${recipientEmail} title="${title}"`);
    // save to DB as pending
    db.run(`INSERT INTO notifications (title, message, recipient, status) VALUES (?, ?, ?, ?)`,
      [title, message, recipientEmail, 'pending'],
      function(err) {
        if (err) {
          logger.error('DB insert error: ' + err.message);
          return res.status(500).json({ ok: false, error: err.message });
        }
        const id = this.lastID;
        // optimistic socket emission
        io.emit('notification', { title, message, time: new Date().toISOString() });
        // try immediate send (non-blocking)
        sendEmailNow({
          to: recipientEmail,
          subject: `📩 ${title}`,
          text: message,
          html: `<div><h3>${title}</h3><p>${message}</p><hr><small>Sent at ${new Date().toLocaleString()}</small></div>`
        }).then(info => {
          db.run(`UPDATE notifications SET status='sent' WHERE id=?`, [id]);
          logger.info(`Immediate send success id=${id} messageId=${info.messageId}`);
        }).catch(err => {
          logger.warn(`Immediate send failed id=${id}: ${err.message} — will retry via queue`);
        });

        res.json({ ok: true, id });
      }
    );
  } catch (err) {
    logger.error('Notify handler error: ' + err.message);
    res.status(500).json({ ok: false, error: err.message });
  }
});

// -------- sockets --------
io.on('connection', (socket) => {
  logger.info('Socket connected: ' + socket.id);
  socket.on('disconnect', () => logger.info('Socket disconnected: ' + socket.id));
});

// -------- graceful shutdown --------
function shutdown() {
  logger.info('Shutting down server...');
  server.close(() => {
    db.close(() => {
      logger.info('DB closed. Exiting.');
      process.exit(0);
    });
  });
}
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);

// start server
const PORT = process.env.PORT || 3000;
server.listen(PORT, () => logger.info(`Server listening at http://localhost:${PORT}`));
