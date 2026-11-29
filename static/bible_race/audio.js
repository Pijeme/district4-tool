/* One music player and effects context per page; every phone unlocks its own audio. */
window.BibleRaceAudio=window.BibleRaceAudio||(()=>{
 'use strict';
 const defaults={master:1,music:.25,effects:.55,muted:false,ticking:true,reduced:false,vibration:false};
 let settings={...defaults};
 try{settings={...defaults,...JSON.parse(localStorage.getItem('bible-race-online-audio')||'{}')}}catch{}
 for(const k of ['master','music','effects'])settings[k]=Math.max(0,Math.min(1,Number(settings[k])||0));
 const id=globalThis.crypto?.randomUUID?.()||String(Date.now())+Math.random();
 const ownerKey='bible-race-online-sound-owner';
 const music=new Audio();music.id='bible-race-music';music.preload='auto';music.hidden=true;
 document.body.append(music);
 let manifest,context,musicGain,activation=null,musicPending=null,mode='menu',current='',index=0,unlocked=false,gesture=false,ducked=0,ownsAudio=true;
 const buffers=new Map(),files=new Map(),active=new Set(),seen=new Set(),recent=new Map(),played=[];
 const channel=typeof BroadcastChannel!=='undefined'?new BroadcastChannel('bible-race-online-sound'):null;
 const emitState=()=>document.dispatchEvent(new CustomEvent('bible-race-audio-state'));
 function stopEffects(){for(const item of [...active])try{item.source.stop()}catch{}}
 function relinquish(){ownsAudio=false;music.pause();stopEffects();emitState()}
 if(channel)channel.onmessage=e=>{if(e.data?.type==='claim'&&e.data.id!==id)relinquish()};
 window.addEventListener('storage',e=>{if(e.key===ownerKey&&e.newValue!==id)relinquish()});
 function claim(){ownsAudio=true;try{localStorage.setItem(ownerKey,id)}catch{}channel?.postMessage({type:'claim',id})}
 function allowed(){return ownsAudio&&!document.hidden&&!settings.muted&&unlocked}
 function mix(){
  const volume=allowed()?settings.master*settings.music*(ducked?.3:1):0;
  if(musicGain&&context){const at=context.currentTime;musicGain.gain.cancelScheduledValues(at);musicGain.gain.setTargetAtTime(volume,at,.07);music.volume=1}else music.volume=volume;
  for(const item of active)item.gain.gain.value=allowed()?settings.master*settings.effects*item.volume/.55:0;
  document.body.classList.toggle('reduced-motion',settings.reduced);
 }
 function save(){try{localStorage.setItem('bible-race-online-audio',JSON.stringify(settings))}catch{}mix();if(settings.muted){music.pause();stopEffects()}else setMode(mode);emitState()}
 function createContext(){
  if(context&&context.state!=='closed')return context;
  try{
   context=new(window.AudioContext||window.webkitAudioContext)();
   musicGain=context.createGain();musicGain.connect(context.destination);
   context.createMediaElementSource(music).connect(musicGain);
   context.onstatechange=()=>{unlocked=gesture&&context.state==='running';mix();emitState()};
  }catch{context=null;musicGain=null}
  return context;
 }
 function playMusic(){
  if(!allowed()||!music.src)return;
  if(musicPending||!music.paused)return;
  const url=current;
  const pending=music.play();
  if(pending?.then){musicPending=pending;pending.catch(()=>{if(url===current)emitState()}).finally(()=>{if(musicPending===pending)musicPending=null})}
 }
 function setMode(value){
  mode=value;
  const name=mode==='race'?'race_'+(index+1):'menu';
  const url=manifest?.music?.[name]?.url;
  if(!url)return;
  if(current!==url){current=url;music.src=url;music.loop=mode==='menu';musicPending=null}
  mix();playMusic();
 }
 function unlock(){
  gesture=true;claim();const ctx=createContext();
  if(!ctx){unlocked=true;setMode(mode);return Promise.resolve(true)}
  if(ctx.state==='running'){unlocked=true;setMode(mode);return Promise.resolve(true)}
  // Resume is initiated synchronously from capture-phase touch/click/key events.
  if(!activation){activation=ctx.resume().then(()=>{unlocked=ctx.state==='running';setMode(mode);emitState();return unlocked}).catch(()=>false).finally(()=>activation=null)}
  // Prime the media element during the actual gesture for iPhone Safari.
  unlocked=true;setMode(mode);
  return activation;
 }
 music.addEventListener('ended',()=>{if(mode==='race'){index=(index+1)%3;setMode(mode)}});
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
 for(const event of ['pointerup','touchend','click'])document.addEventListener(event,()=>{unlock()},{capture:true,passive:true});
 document.addEventListener('keydown',e=>{if(e.key==='Enter'||e.key===' ')unlock()},{capture:true});
 document.addEventListener('visibilitychange',()=>{if(document.hidden){music.pause();stopEffects()}else if(gesture)unlock();mix()});
 window.addEventListener('pagehide',()=>{music.pause();stopEffects()});
 window.addEventListener('pageshow',()=>{if(gesture&&!document.hidden)unlock()});
 return{ready,unlock,play,setMode,settings,save,get enabled(){return allowed()&&(!context||context.state==='running')},get debug(){return{context:context?.state||'not-started',enabled:this.enabled,musicPlaying:!music.paused,activeEffects:active.size,musicPlayers:document.querySelectorAll('#bible-race-music').length,played:[...played]}}};
})();
