/* Native HTML audio for music; independent Web Audio for player-specific effects. */
window.BibleRaceAudio=window.BibleRaceAudio||(()=>{
 'use strict';
 const defaults={master:1,music:.25,effects:.55,muted:false,ticking:true,reduced:false,vibration:false};
 let settings={...defaults};
 try{settings={...defaults,...JSON.parse(localStorage.getItem('bible-race-online-audio')||'{}')}}catch{}
 for(const k of ['master','music','effects'])settings[k]=Math.max(0,Math.min(1,Number(settings[k])||0));
 const id=globalThis.crypto?.randomUUID?.()||String(Date.now())+Math.random();
 const ownerKey='bible-race-online-sound-owner';
 const music=new Audio();music.id='bible-race-music';music.preload='auto';music.hidden=true;music.setAttribute('playsinline','');
 document.body.append(music);
 let manifest,context,activation=null,musicPending=null,mode='menu',current='',index=0,unlocked=false,gesture=false,ducked=0,ownsAudio=true;
 let raceClock=null,lastAttempt=-Infinity,musicError='',lastProbe=-Infinity;
 const durations=[0,0,0],probes=new Map();
 const buffers=new Map(),files=new Map(),active=new Set(),seen=new Set(),recent=new Map(),played=[];
 const channel=typeof BroadcastChannel!=='undefined'?new BroadcastChannel('bible-race-online-sound'):null;
 const emitState=()=>document.dispatchEvent(new CustomEvent('bible-race-audio-state'));
 function stopEffects(){for(const item of [...active])try{item.source.stop()}catch{}}
 function relinquish(){ownsAudio=false;music.pause();stopEffects();emitState()}
 if(channel)channel.onmessage=e=>{if(e.data?.type==='claim'&&e.data.id!==id)relinquish()};
 window.addEventListener('storage',e=>{if(e.key===ownerKey&&e.newValue!==id)relinquish()});
 function claim(){ownsAudio=true;try{localStorage.setItem(ownerKey,id)}catch{}channel?.postMessage({type:'claim',id})}
 function allowed(){return ownsAudio&&!document.hidden&&!settings.muted&&unlocked}
 function musicAllowed(){return ownsAudio&&!document.hidden&&!settings.muted&&gesture&&settings.master>0&&settings.music>0}
 function mix(){
  const volume=musicAllowed()?settings.master*settings.music*(ducked?.3:1):0;
  // iOS may ignore HTMLMediaElement.volume; mute/pause still work and hardware volume remains available.
  music.volume=volume;music.muted=volume===0;
  for(const item of active)item.gain.gain.value=allowed()?settings.master*settings.effects*item.volume/.55:0;
  document.body.classList.toggle('reduced-motion',settings.reduced);
 }
 function save(){try{localStorage.setItem('bible-race-online-audio',JSON.stringify(settings))}catch{}mix();if(settings.muted){music.pause();stopEffects()}else alignMusic(true);emitState()}
 function createContext(){
  if(context&&context.state!=='closed')return context;
  try{
   context=new(window.AudioContext||window.webkitAudioContext)();
   context.onstatechange=()=>{unlocked=gesture&&context.state==='running';mix();emitState()};
  }catch{context=null}
  return context;
 }
 function playMusic(userGesture=false){
  if(!musicAllowed()||!current){music.pause();return Promise.resolve(false)}
  if(musicPending)return musicPending;
  if(music.error&&userGesture){try{music.load()}catch{}}
  if(!music.paused&&!music.ended&&!music.error)return Promise.resolve(true);
  if(!userGesture&&performance.now()-lastAttempt<3000)return Promise.resolve(false);
  lastAttempt=performance.now();
  const url=current;let attempt;
  try{attempt=music.play()}catch(e){musicError=e.name||'Music playback failed';emitState();return Promise.resolve(false)}
  const pending=Promise.resolve(attempt).then(()=>{if(current===url){musicError='';emitState()}return current===url&&!music.paused}).catch(e=>{if(current===url){musicError=e.name||'Music playback failed';emitState()}return false}).finally(()=>{if(musicPending===pending)musicPending=null});
  musicPending=pending;return pending;
 }
 function trackUrl(i){return manifest?.music?.['race_'+(i+1)]?.url}
 function rememberDuration(i,value){if(Number.isFinite(value)&&value>0)durations[i]=value}
 function probeDurations(){
  if(!manifest||!gesture||document.hidden||!musicAllowed()||durations.every(Boolean)||performance.now()-lastProbe<15000)return;
  lastProbe=performance.now();
  for(let i=0;i<3;i++){
   const url=trackUrl(i);if(!url||durations[i]||probes.has(i))continue;
   const probe=new Audio();probe.preload='metadata';let timer;
   const finish=()=>{rememberDuration(i,probe.duration);clearTimeout(timer);probes.delete(i);probe.onloadedmetadata=null;probe.onerror=null;try{probe.removeAttribute('src');probe.load()}catch{}};
   probes.set(i,probe);probe.onloadedmetadata=finish;probe.onerror=finish;timer=setTimeout(finish,12000);probe.src=url;
   try{probe.load()}catch{finish()}
  }
 }
 function target(){
  if(!raceClock)return null;
  let elapsed;
  try{elapsed=Math.max(0,raceClock.now()-raceClock.startedAt)}catch{return null}
  if(!Number.isFinite(elapsed))return null;
  if(durations.every(Boolean))elapsed%=durations.reduce((sum,d)=>sum+d,0);
  for(let i=0;i<3;i++){
   if(!durations[i])return i===0?{index:0,offset:elapsed}:null;
   if(elapsed<durations[i])return {index:i,offset:elapsed};
   elapsed-=durations[i];
  }
  return null;
 }
 function alignMusic(userGesture=false){
  if(!manifest)return Promise.resolve(false);
  const desired=mode==='race'?target():null;
  if(desired)index=desired.index;
  const url=mode==='race'?trackUrl(index):manifest.music?.menu?.url;
  if(!url)return Promise.resolve(false);
  if(current!==url){current=url;music.src=url;music.loop=mode==='menu';musicPending=null;lastAttempt=-Infinity;musicError=''}
  if(mode==='race'&&musicAllowed()&&desired&&music.readyState>=1&&Number.isFinite(music.duration)&&desired.offset<music.duration&&Math.abs(music.currentTime-desired.offset)>1.5){
   try{music.currentTime=desired.offset}catch{}
  }
  mix();
  const started=playMusic(userGesture);
  // Preload track metadata independently of gameplay; music play retains the gesture.
  probeDurations();
  return started;
 }
 function setMode(value,clock){
  const changed=mode!==value||(value==='race'&&clock&&clock.id!==raceClock?.id);
  if(changed)index=0;
  mode=value;
  if(value!=='race')raceClock=null;else if(clock)raceClock=clock;
  return alignMusic();
 }
 function unlock(userGesture=true){
  if(userGesture){gesture=true;claim()}
  if(!gesture||!ownsAudio||document.hidden||settings.muted)return Promise.resolve(false);
  const ctx=createContext();
  if(ctx&&ctx.state!=='running'&&!activation){
   try{activation=Promise.resolve(ctx.resume()).then(()=>{unlocked=ctx.state==='running';mix();emitState();return unlocked}).catch(()=>false).finally(()=>activation=null)}catch{unlocked=false}
  }else if(ctx?.state==='running')unlocked=true;
  // Start native music on the same tap, without waiting for Web Audio resume.
  const musicStarted=alignMusic(userGesture);
  return Promise.all([activation||Promise.resolve(unlocked),musicStarted]).then(()=>{emitState();return api.enabled});
 }
 music.addEventListener('loadedmetadata',()=>{if(mode==='race'&&current===trackUrl(index))rememberDuration(index,music.duration);alignMusic()});
 music.addEventListener('ended',()=>{if(mode==='race'){index=(index+1)%3;alignMusic()}});
 music.addEventListener('playing',emitState);
 music.addEventListener('error',()=>{musicError='Media error '+(music.error?.code||'unknown');emitState()});
 // Server clock alignment is local and independent of network/gameplay updates.
 setInterval(()=>{if(mode==='race'&&musicAllowed())alignMusic()},1000);
 async function audioFetch(url,read,timeout=25000){
  const controller=new AbortController(),timer=setTimeout(()=>controller.abort(),timeout);
  try{const response=await fetch(url,{signal:controller.signal,cache:'force-cache'});if(!response.ok)throw Error('Missing audio');return await read(response)}finally{clearTimeout(timer)}
 }
 function file(url){if(!files.has(url)){const pending=audioFetch(url,r=>r.arrayBuffer());files.set(url,pending);pending.catch(()=>files.delete(url))}return files.get(url)}
 // Warm complete music files in the HTTP cache while preserving native media
 // playback and Range requests. Browser cache reuse is not guaranteed.
 function preloadJobs(){
  if(!manifest)return [];
  const effects=[...new Set(Object.values(manifest.effects||{}).map(e=>e.url).filter(Boolean))];
  const musicUrls=[...new Set(Object.values(manifest.music||{}).map(e=>e.url).filter(Boolean))];
  return [...effects.map(url=>({label:'Preparing sound effects',run:()=>file(url)})),
          ...musicUrls.map(url=>({label:'Preparing background music',run:()=>audioFetch(url,r=>r.arrayBuffer(),45000)}))];
 }
 const ready=audioFetch('/static/bible_race/assets/audio/manifest.json',r=>r.json()).then(value=>{
  manifest=value;alignMusic();
  for(const name of ['button_click','character_selected','answer_selected','question_appear','timer_urgent','powerup_countdown']){const effect=manifest.effects[name];if(effect)file(effect.url).catch(()=>{})}
  return true;
 });
 ready.catch(()=>{});
 async function play(name,key){
  if(!manifest||!gesture||settings.muted||document.hidden||!ownsAudio)return;
  if(!settings.ticking&&['timer_tick','timer_urgent','powerup_countdown'].includes(name))return;
  const effect=manifest.effects[name];if(!effect)return;
  if(key&&seen.has(key))return;
  const at=performance.now();
  if(!key&&at-(recent.get(name)||-1000)<100)return;
  recent.set(name,at);if(key){seen.add(key);if(seen.size>800)seen.delete(seen.values().next().value)}
  try{
   if(activation)await activation;
   if(!allowed()||!context||context.state!=='running')return;
   if(!buffers.has(effect.url))buffers.set(effect.url,file(effect.url).then(data=>context.decodeAudioData(data.slice(0))));
   const buffer=await buffers.get(effect.url);
   if(!allowed()||performance.now()-at>2000||active.size>=4)return;
   const source=context.createBufferSource(),gain=context.createGain();source.buffer=buffer;source.connect(gain);gain.connect(context.destination);
   const item={source,gain,volume:effect.volume??.55};active.add(item);const duck=effect.priority>=3;if(duck)ducked++;
   source.onended=()=>{active.delete(item);if(duck)ducked=Math.max(0,ducked-1);mix()};mix();source.start();
   played.push({name,key:key||null,at:performance.now()});if(played.length>300)played.shift();
   if(settings.vibration&&effect.priority>=3&&navigator.vibrate)navigator.vibrate(25);
  }catch{buffers.delete(effect.url)}
 }
 // Activation precedes target handlers, including form submissions on the creator's phone.
 for(const event of ['pointerup','touchend','click'])document.addEventListener(event,()=>{if(!document.body.classList.contains('race-startup'))unlock()},{capture:true,passive:true});
 document.addEventListener('keydown',e=>{if(!document.body.classList.contains('race-startup')&&(e.key==='Enter'||e.key===' '))unlock()},{capture:true});
 document.addEventListener('visibilitychange',()=>{if(document.hidden){music.pause();stopEffects()}else if(gesture&&ownsAudio)unlock(false);mix()});
 window.addEventListener('pagehide',()=>{music.pause();stopEffects()});
 window.addEventListener('pageshow',()=>{if(gesture&&!document.hidden&&ownsAudio)unlock(false)});
 const api={ready,preloadJobs,unlock,play,setMode,settings,save,get enabled(){return (settings.music===0||!music.paused&&!music.error)&&(settings.effects===0||allowed()&&context?.state==='running')&&gesture&&ownsAudio&&!document.hidden&&!settings.muted},get debug(){return{context:context?.state||'not-started',enabled:this.enabled,musicPlaying:!music.paused,musicError,musicTrack:mode==='race'?'race_'+(index+1):'menu',musicPosition:music.currentTime,durations:[...durations],activeEffects:active.size,musicPlayers:document.querySelectorAll('#bible-race-music').length,played:[...played]}}};return api;
})();
