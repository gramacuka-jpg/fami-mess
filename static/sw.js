const CACHE = "fami-v2";
self.addEventListener("install", e => e.waitUntil(caches.open(CACHE).then(c => c.addAll(["/app/"]))));
self.addEventListener("fetch", e => {
  if (e.request.method !== "GET") return;
  e.respondWith(caches.match(e.request).then(r => r || fetch(e.request)));
});
