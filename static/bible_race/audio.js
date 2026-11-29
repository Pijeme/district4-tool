/* One music player and effects context per page; every phone unlocks its own audio. */
window.BibleRaceAudio=window.BibleRaceAudio||(()=>{
 'use strict';
 const defaults={master:1,music:.25,effects:.55,muted:false,ticking:true,reduced:false,vibration:false};
 let settings={...defaults};
 try{settings={...defaults,...JSON.parse(localStorage.getItem('bible-race-online-audio')||'{}')}}catch{}
 for(const k of ['master','music','effects'])settings[k]=Math.max(0,Math.min(1,Number(settings[k])||0));
 const id=globalThis.crypto?.randomUUID?.()||String(Date.now())+Math.random();
 const ownerKey='bible-race-online-sound-owner';
 const music=new Audio();music.id='bible-race-music';music.preload='metadata';music.hidden=true;music.setAttribute('playsinline','');
 document.body.append(music);
 let manifest,context,musicGain,activation=null,musicPending=null,mode='menu',current='',index=0,unlocked=false,gesture=false,ducked=0,ownsAudio=true,lastError='';
 const buffers=new Map(),files=new Map(),active=new Set(),seen=new Set(),recent=new Map(),played=[];
 const nativePool=[];
 const ios=/iPad|iPhone|iPod/.test(navigator.userAgent||'')||(navigator.platform==='MacIntel'&&navigator.maxTouchPoints>1);
 let nativePreferred=false,effectError='',effectBackend='none';
 // A short silent PCM WAV primes reusable media elements without an audible sound.
 const silentWav='data:audio/wav;base64,UklGRkQDAABXQVZFZm10IBAAAAABAAEAQB8AAEAfAAABAAgAZGF0YSADAACAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgA==';
 const channel=typeof BroadcastChannel!=='undefined'?new BroadcastChannel('bible-race-online-sound'):null;
 const emitState=()=>document.dispatchEvent(new CustomEvent('bible-race-audio-state'));
 function stopEffects(){for(const item of [...active])try{item.source.stop()}catch{};for(const slot of nativePool)if(slot.finish)slot.finish(true)}
 function relinquish(){ownsAudio=false;music.pause();stopEffects();emitState()}
 if(channel)channel.onmessage=e=>{if(e.data?.type==='claim'&&e.data.id!==id)relinquish()};
 window.addEventListener('storage',e=>{if(e.key===ownerKey&&e.newValue!==id)relinquish()});
 function claim(){ownsAudio=true;try{localStorage.setItem(ownerKey,id)}catch{}channel?.postMessage({type:'claim',id})}
 function allowed(){return ownsAudio&&!document.hidden&&!settings.muted&&gesture}
 function mix(){
  const volume=allowed()?settings.master*settings.music*(ducked?.3:1):0;
  if(musicGain&&context){const at=context.currentTime;musicGain.gain.cancelScheduledValues(at);musicGain.gain.setTargetAtTime(volume,at,.07);music.volume=1;music.muted=false}else{music.volume=volume;music.muted=volume===0}
  for(const item of active)item.gain.gain.value=allowed()?settings.master*settings.effects*item.volume/.55:0;
  for(const slot of nativePool)if(slot.finish){const volume=allowed()?Math.min(1,settings.master*settings.effects*slot.volume/.55):0;slot.audio.volume=volume;slot.audio.muted=volume===0}
  document.body.classList.toggle('reduced-motion',settings.reduced);
 }
 function save(){try{localStorage.setItem('bible-race-online-audio',JSON.stringify(settings))}catch{}mix();if(settings.muted){music.pause();stopEffects()}else setMode(mode);emitState()}
 function createContext(){
  if(context&&context.state!=='closed')return context;
  try{
   context=new(window.AudioContext||window.webkitAudioContext)();
   const ctx=context;
   ctx.onstatechange=()=>{if(context!==ctx)return;unlocked=gesture&&ctx.state==='running';mix();emitState()};
   if(!nativePreferred)try{musicGain=ctx.createGain();musicGain.connect(ctx.destination);ctx.createMediaElementSource(music).connect(musicGain)}catch(e){musicGain=null;lastError='Music mixer: '+(e.name||'unavailable')}
  }catch(e){context=null;musicGain=null;lastError='Audio context: '+(e.name||'unavailable')}
  return context;
 }
 function playMusic(){
  if(!allowed()||!current)return Promise.resolve(false);
  if(musicPending)return musicPending;
  if(!music.paused)return Promise.resolve(true);
  const url=current;
  // Call play synchronously while the tap still grants media activation.
  let attempt;try{attempt=music.play()}catch(e){lastError=e.name||'Music play failed';emitState();return Promise.resolve(false)}
  const pending=Promise.resolve(attempt).then(()=>{if(url===current){lastError='';emitState()}return url===current&&!music.paused}).catch(e=>{if(url===current){lastError=e.name||'Music play failed';emitState()}return false}).finally(()=>{if(musicPending===pending)musicPending=null});
  musicPending=pending;return pending;
 }
 function setMode(value){
  mode=value;
  const name=mode==='race'?'race_'+(index+1):'menu';
  const url=manifest?.music?.[name]?.url;
  if(!url)return;
  if(current!==url){current=url;music.src=url;music.loop=mode==='menu';musicPending=null}
  mix();return playMusic();
 }
 function unlock(userGesture=true){
  if(userGesture){
   gesture=true;claim();
   // Safari's ambient Web Audio respects the ring/silent switch. This is a
   // music-playing game, so use the media playback category when supported.
   try{if(navigator.audioSession&&navigator.audioSession.type!=='playback')navigator.audioSession.type='playback'}catch{}
   // On older iOS without a playback session, use native media for both music
   // and effects. Prepare a fallback pool even on modern iOS for decode/resume failures.
   if(!context)nativePreferred=ios&&navigator.audioSession?.type!=='playback';
  }
  if(!gesture||!ownsAudio||document.hidden||settings.muted)return Promise.resolve(false);
  const ctx=nativePreferred?null:createContext();
  if(userGesture&&(ios||!ctx))primeNative();
  // Both resume and play must start inside the gesture, not after an await.
  if(ctx&&ctx.state!=='running'&&!activation){
   try{activation=Promise.resolve(ctx.resume()).then(()=>{unlocked=ctx.state==='running';if(!unlocked)lastError='Audio context: '+ctx.state;mix();emitState();return unlocked}).catch(e=>{unlocked=false;lastError=e.name||'Audio resume failed';emitState();return false}).finally(()=>activation=null)}catch(e){unlocked=false;lastError=e.name||'Audio resume failed'}
  }else if(ctx?.state==='running')unlocked=true;
  const musicStarted=setMode(mode);
  return Promise.all([activation||Promise.resolve(unlocked),musicStarted]).then(()=>{emitState();return api.enabled});
 }
 music.addEventListener('ended',()=>{if(mode==='race'){index=(index+1)%3;setMode(mode)}});
 function primeNative(){
  while(nativePool.length<4){const audio=new Audio();audio.preload='auto';audio.hidden=true;audio.setAttribute('playsinline','');document.body.append(audio);nativePool.push({audio,primed:false,priming:null,finish:null,volume:.55})}
  for(const slot of nativePool){if(slot.primed||slot.priming||slot.finish)continue;slot.audio.src=silentWav;slot.audio.muted=false;slot.audio.volume=1;
   try{slot.priming=Promise.resolve(slot.audio.play()).then(()=>{slot.primed=true;slot.audio.pause()}).catch(e=>{effectError='Effect activation: '+(e.name||'failed')}).finally(()=>{slot.priming=null})}catch(e){slot.priming=null;effectError='Effect activation: '+(e.name||'failed')}
  }
 }
 function recordEffect(name,key,effect,backend){effectBackend=backend;effectError='';played.push({name,key:key||null,at:performance.now(),backend});if(played.length>300)played.shift();if(settings.vibration&&effect.priority>=3&&navigator.vibrate)navigator.vibrate(25)}
 async function nativeEffect(effect,name,key,at){
  if(!allowed()||performance.now()-at>2000||active.size+nativePool.filter(s=>s.finish).length>=4)return false;
  let slot=nativePool.find(s=>s.primed&&!s.priming&&!s.finish);
  if(!slot){const pending=nativePool.filter(s=>s.priming).map(s=>s.priming);if(pending.length)await Promise.race([Promise.all(pending),new Promise(resolve=>setTimeout(resolve,300))]);slot=nativePool.find(s=>s.primed&&!s.priming&&!s.finish)}
  if(!allowed()||performance.now()-at>2000||active.size+nativePool.filter(s=>s.finish).length>=4)return false;
  if(!slot){effectError='No activated media effect player';return false}
  const audio=slot.audio,duck=effect.priority>=3;slot.volume=effect.volume??.55;if(duck)ducked++;
  const finish=(stop=false)=>{if(slot.finish!==finish)return;slot.finish=null;audio.onended=null;audio.onerror=null;if(stop)audio.pause();if(duck)ducked=Math.max(0,ducked-1);mix()};slot.finish=finish;
  audio.onended=()=>finish();audio.onerror=()=>{effectError='Effect media error '+(audio.error?.code||'unknown');finish(true)};
  try{audio.src=effect.url;mix();await audio.play();if(slot.finish!==finish)return false;recordEffect(name,key,effect,'native');return true}catch(e){effectError='Effect playback: '+(e.name||'failed');finish(true);return false}
 }
 function file(url){if(!files.has(url)){const pending=fetch(url).then(r=>{if(!r.ok)throw Error('Missing audio');return r.arrayBuffer()});files.set(url,pending);pending.catch(()=>files.delete(url))}return files.get(url)}
 const ready=fetch('/static/bible_race/assets/audio/manifest.json').then(r=>{if(!r.ok)throw Error('Audio manifest unavailable');return r.json()}).then(value=>{
  manifest=value;setMode(mode);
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
   if(activation&&context?.state!=='running')await Promise.race([activation,new Promise(resolve=>setTimeout(resolve,300))]);
   if(!allowed())return;
   if(nativePreferred||!context||context.state!=='running'){await nativeEffect(effect,name,key,at);return}
   const ctx=context;
   if(!buffers.has(effect.url))buffers.set(effect.url,file(effect.url).then(data=>new Promise((resolve,reject)=>{const result=ctx.decodeAudioData(data.slice(0),resolve,reject);if(result?.then)result.then(resolve,reject)})));
   const buffer=await buffers.get(effect.url);
   if(!allowed()||performance.now()-at>2000||active.size+nativePool.filter(s=>s.finish).length>=4)return;
   if(ctx.state!=='running'){await nativeEffect(effect,name,key,at);return}
   const source=ctx.createBufferSource(),gain=ctx.createGain();source.buffer=buffer;source.connect(gain);gain.connect(ctx.destination);
   const item={source,gain,volume:effect.volume??.55};active.add(item);const duck=effect.priority>=3;if(duck)ducked++;
   const finish=()=>{if(!active.delete(item))return;if(duck)ducked=Math.max(0,ducked-1);mix()};source.onended=finish;mix();try{source.start()}catch(e){finish();throw e}
   recordEffect(name,key,effect,'web-audio');
  }catch(e){buffers.delete(effect.url);effectError='Effect decode/start: '+(e.name||'failed');await nativeEffect(effect,name,key,at)}
 }
 // Activation precedes target handlers, including form submissions on the creator's phone.
 for(const event of ['pointerup','touchend','click'])document.addEventListener(event,()=>{unlock()},{capture:true,passive:true});
 document.addEventListener('keydown',e=>{if(e.key==='Enter'||e.key===' ')unlock()},{capture:true});
 document.addEventListener('visibilitychange',()=>{if(document.hidden){music.pause();stopEffects()}else if(gesture&&ownsAudio)unlock(false);mix()});
 window.addEventListener('pagehide',()=>{music.pause();stopEffects()});
 window.addEventListener('pageshow',()=>{if(gesture&&!document.hidden&&ownsAudio)unlock(false)});
 music.addEventListener('playing',emitState);
 music.addEventListener('error',()=>{lastError='Media error '+(music.error?.code||'unknown');emitState()});
 const api={ready,unlock,play,setMode,settings,save,get enabled(){return allowed()&&(nativePreferred||!context||context.state==='running'||nativePool.some(s=>s.primed))&&!!current&&!music.paused&&!music.error},get debug(){return{context:context?.state||'not-started',enabled:this.enabled,musicPlaying:!music.paused,lastError,mediaError:music.error?.code||null,mediaReadyState:music.readyState,sessionType:navigator.audioSession?.type||'unsupported',effectBackend,effectError,nativeEffectsReady:nativePool.filter(s=>s.primed).length,activeEffects:active.size+nativePool.filter(s=>s.finish).length,musicPlayers:document.querySelectorAll('#bible-race-music').length,played:[...played]}}};
 return api;
})();
