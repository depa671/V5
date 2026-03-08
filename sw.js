// FX APEX Ultra v5 — Service Worker
const CACHE = 'fxapex-v5';
const SHELL = ['/', '/index.html', '/app.js', '/style.css', '/manifest.json'];

self.addEventListener('install', e => {
  e.waitUntil(caches.open(CACHE).then(c => c.addAll(SHELL).catch(() => {})));
  self.skipWaiting();
});
self.addEventListener('activate', e => {
  e.waitUntil(caches.keys().then(keys => Promise.all(keys.filter(k => k !== CACHE).map(k => caches.delete(k)))));
  self.clients.claim();
});
self.addEventListener('fetch', e => {
  if (e.request.url.includes('anthropic.com') || e.request.url.includes('tradingview.com') ||
      e.request.url.includes('twelvedata.com') || e.request.url.includes('oanda.com')) return;
  e.respondWith(caches.match(e.request).then(hit => {
    if (hit) return hit;
    return fetch(e.request).then(resp => {
      if (resp && resp.status === 200 && e.request.method === 'GET')
        caches.open(CACHE).then(c => c.put(e.request, resp.clone()));
      return resp;
    }).catch(() => caches.match('/index.html'));
  }));
});
self.addEventListener('push', e => {
  const d = e.data?.json() || {};
  e.waitUntil(self.registration.showNotification(d.title || 'FX APEX Signal', {
    body: d.body || 'New ICT/SMC signal — tap to view',
    tag: 'fxapex-signal', renotify: true,
    vibrate: d.type === 'buy' ? [80,40,80,40,160] : [40,30,160,30,40],
    data: { url: '/?screen=signals' },
    actions: [{ action: 'view', title: '📊 View Signal' }, { action: 'dismiss', title: 'Dismiss' }],
  }));
});
self.addEventListener('notificationclick', e => {
  e.notification.close();
  if (e.action === 'dismiss') return;
  e.waitUntil(clients.matchAll({ type: 'window', includeUncontrolled: true }).then(all => {
    const open = all.find(c => c.url.includes(self.location.origin));
    if (open) { open.focus(); open.postMessage({ type: 'navigate', screen: 'signals' }); }
    else clients.openWindow('/?screen=signals');
  }));
});
