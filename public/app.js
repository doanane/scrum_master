/**
 * public/app.js
 * - Connects to socket.io
 * - Handles contactForm submission, queues when offline, retries with backoff
 * - Shows toast notifications for status and realtime messages
 * - Sends POST /notify with recipientEmail set to your Gmail
 */

(function () {
  const socket = io();
  const form = document.getElementById('contactForm');
  const toastContainer = document.getElementById('toast-container');

  const QUEUE_KEY = 'notify_queue_v1';
  let queue = loadQueue();

  // show toast helper
  function showToast(title, message, timeout = 4000) {
    const el = document.createElement('div');
    el.className = 'toast';
    el.innerHTML = `<h4>${escapeHtml(title)}</h4><p>${escapeHtml(message)}</p>`;
    toastContainer.appendChild(el);
    setTimeout(() => el.remove(), timeout);
  }

  // escape helper
  function escapeHtml(s) {
    return String(s).replace(/[&<>"']/g, (c) => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  }

  // socket realtime notifications
  socket.on('notification', (data) => {
    const title = data.title || 'Notification';
    const msg = data.message || '';
    showToast(title, msg, 5000);
  });

  // form submit
  if (form) {
    form.addEventListener('submit', async (e) => {
      e.preventDefault();
      const name = document.getElementById('name').value.trim() || 'Anonymous';
      const email = document.getElementById('email').value.trim() || '';
      const message = document.getElementById('message').value.trim() || '';

      const payload = {
        title: `Message from ${name}`,
        message: message,
        recipientEmail: 'anane365221@gmail.com'
      };

      // queuing for resilience
      queue.push({ payload, attempts: 0, lastAttempt: 0 });
      saveQueue();
      showToast('Queued', 'Message queued for delivery (will retry automatically).', 3000);
      form.reset();
      await flushQueue(); // best-effort immediate send
    });
  }

  // try to flush queue (with backoff)
  async function flushQueue() {
    if (!queue.length) return;
    for (let i = 0; i < queue.length; i++) {
      const item = queue[i];
      const backoffMs = Math.min(60000, (item.attempts ** 2) * 1000);
      if (item.attempts > 0 && Date.now() - item.lastAttempt < backoffMs) continue;

      item.attempts += 1;
      item.lastAttempt = Date.now();
      try {
        const ok = await trySend(item.payload);
        if (ok) {
          showToast('Sent', 'Message delivered successfully.', 3000);
          queue.splice(i, 1);
          i--;
          saveQueue();
        } else {
          showToast('Retrying', 'Delivery failed; will retry.', 2000);
        }
      } catch (err) {
        console.warn('Flush error', err);
      }
    }
  }

  async function trySend(payload) {
    try {
      const controller = new AbortController();
      const timeout = setTimeout(() => controller.abort(), 12_000);
      const resp = await fetch('/notify', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
        signal: controller.signal
      });
      clearTimeout(timeout);
      if (!resp.ok) {
        console.warn('Server returned error on /notify', resp.status);
        return false;
      }
      const j = await resp.json().catch(() => ({}));
      return !!j.ok;
    } catch (err) {
      console.warn('Network error when sending', err);
      return false;
    }
  }

  // periodically try to flush
  setInterval(flushQueue, 15000);
  // initial attempt
  flushQueue();

  function loadQueue() {
    try {
      const raw = localStorage.getItem(QUEUE_KEY);
      return raw ? JSON.parse(raw) : [];
    } catch (e) { return []; }
  }
  function saveQueue() {
    try { localStorage.setItem(QUEUE_KEY, JSON.stringify(queue)); } catch (e) {}
  }

})();
