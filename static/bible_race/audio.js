/* Each phone owns its music and effects. No remote playback commands. */
window.BibleRaceAudio=(()=>{
 'use strict';
 const defaults={master:1,music:.25,effects:.55,muted:false,ticking:true,reduced:false,vibration:false};
 let settings={...defaults};
 try{settings={...defaults,...JSON.parse(localStorage.getItem('bible-race-online-audio')||'{}')}}catch{}
 for(const k of ['master','music','effects'])settings[k]=Math.max(0,Math.min(1,Number(settings[k])||0));
 let manifest,context,unlocked=false,mode='menu',current='',index=0,ducked=0;
 const music=new Audio();music.preload='none';
 const buffers=new Map(),active=new Set(),seen=new Set();
 const ready=fetch('/static/bible_race/assets/audio/manifest.json').then(r=>{if(!r.ok)throw Error('Audio manifest unavailable');return r.json()}).then(m=>{manifest=m;return true});
 function mix(){music.volume=settings.muted||document.hidden?0:settings.master*settings.music*(ducked?.3:1);for(const s of active)s.gain.gain.value=settings.muted?0:settings.master*settings.effects*s.volume;document.body.classList.toggle('reduced-motion',settings.reduced)}
 function save(){try{localStorage.setItem('bible-race-online-audio',JSON.stringify(settings))}catch{}mix()}
 function setMode(value){mode=value;const name=mode==='race'?'race_'+(index+1):'menu';if(!manifest||!unlocked)return;const url=manifest.music[name]?.url;if(url&&current!==url){current=url;music.src=url;music.loop=mode==='menu';music.play().catch(()=>{});}else if(music.paused&&!document.hidden)music.play().catch(()=>{});mix()}
 function unlock(){unlocked=true;try{context=context||new(window.AudioContext||window.webkitAudioContext)();context.resume().catch(()=>{})}catch{}setMode(mode)}
 music.addEventListener('ended',()=>{if(mode==='race'){index=(index+1)%3;setMode(mode)}});
 async function play(name,key){
  if(!manifest||!unlocked||settings.muted||!context||context.state!=='running'||active.size>=4)return;
  if(key&&seen.has(key))return;if(key){seen.add(key);if(seen.size>500)seen.delete(seen.values().next().value)}
  if(!settings.ticking&&['timer_tick','timer_urgent','powerup_countdown'].includes(name))return;
  const effect=manifest.effects[name];if(!effect)return;
  if(settings.vibration&&effect.priority>=3&&navigator.vibrate)navigator.vibrate(25);
  const requested=performance.now();
  try{
   if(!buffers.has(name))buffers.set(name,fetch(effect.url).then(r=>{if(!r.ok)throw Error('Missing audio');return r.arrayBuffer()}).then(data=>context.decodeAudioData(data)));
   const buffer=await buffers.get(name);if(document.hidden||performance.now()-requested>1500||active.size>=4)return;
   const source=context.createBufferSource(),gain=context.createGain();source.buffer=buffer;source.connect(gain);gain.connect(context.destination);
   const item={source,gain,volume:effect.volume||.55};active.add(item);const duck=effect.priority>=3;if(duck)ducked++;mix();
   source.onended=()=>{active.delete(item);if(duck)ducked=Math.max(0,ducked-1);mix()};source.start();
  }catch{buffers.delete(name)}
 }
 document.addEventListener('visibilitychange',()=>{if(document.hidden){music.pause();for(const s of active)try{s.source.stop()}catch{}}else if(unlocked){context?.resume().catch(()=>{});setMode(mode)}mix()});
 return{ready,unlock,play,setMode,settings,save,get enabled(){return unlocked&&(!context||context.state==='running')}};
})();
