/* Cache only public game assets. Sessions, selfies, questions and APIs stay online. */
const CACHE='bible-race-beta-6';
self.addEventListener('install',event=>event.waitUntil(self.skipWaiting()));
self.addEventListener('activate',e=>e.waitUntil(caches.keys().then(keys=>Promise.all(keys.filter(k=>k.startsWith('bible-race-')&&k!==CACHE).map(k=>caches.delete(k)))).then(()=>self.clients.claim())));
self.addEventListener('fetch',event=>{
 const url=new URL(event.request.url);
 if(event.request.method!=='GET'||url.origin!==self.location.origin||!url.pathname.startsWith('/static/bible_race/'))return;
 // Safari streams MP3s using Range requests. Let the browser/origin handle
 // media directly; Cache.put rejects 206 and Cache.match ignores Range.
 if(event.request.headers.has('Range')||url.pathname.startsWith('/static/bible_race/assets/audio/'))return;
 event.respondWith(caches.open(CACHE).then(async cache=>{
   const cached=await cache.match(event.request);
   if(cached)return cached;
   const response=await fetch(event.request);
   if(response.ok&&response.status!==206)try{await cache.put(event.request,response.clone())}catch{}
   return response;
 }));
});
