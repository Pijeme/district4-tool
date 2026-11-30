(()=>{
 'use strict';
 const $=s=>document.querySelector(s),app=$('#app'),audio=window.BibleRaceAudio;
 const API='/bible-games/race/api/',ASSETS='/static/bible_race/assets/';
 const esc=v=>String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
 const sprite=(p,pose='idle')=>ASSETS+`characters/${p.character}/${p.character}_${pose}.webp`;
 const modes={new_believers:'New Believers',sunday_school_teacher:'Sunday School Teacher',pastor:'Pastor'};
 const envs=[{name:'Green Pastures',min:0,max:5,file:'zone_01_pastures.webp'},{name:'The Wilderness',min:6,max:10,file:'zone_02_wilderness.webp'},{name:'Mountain Journey',min:11,max:15,file:'zone_03_mountains.webp'},{name:'Promised Destination',min:16,max:20,file:'zone_04_destination.webp'}];
 // Original normalized road boundaries and depth multiplier, mapped to the mobile crop.
 const guides=[[.075,.985,.375,.625,.20,.80],[.075,.985,.37,.635,.215,.785],[.075,.985,.38,.625,.20,.79],[.245,.985,.405,.595,.19,.81]];
 const zoneFor=level=>envs.findIndex(e=>level>=e.min&&level<=e.max);
 let boot,csrf='',me=null,state=null,socket=null,view='',busy=false,selected='lion',targetPower=null,basePerf=0,baseServer=0,noticeTimer,phaseKey='',tickKey='',polling=false,lastVersion=-1,lastMatch='',network='Connecting',invite=new URL(location.href).searchParams.get('room')||'',lastOnline=performance.now(),recoveryContinue=null;
 const seenEffects=new Set();
 let leavingRoom=false;
 let lastSocketOk=-Infinity,lastPollStarted=-Infinity,heartbeatPending=false,connectionOnline=true;
 const ONLINE_GRACE=12000,SOCKET_GRACE=12000;
 let powerPending=null,powerError='',powerRound='',railKey='',toastRound='';
 const shownPowerToasts=new Set();
 const powerTypes=['freeze','backward','shield'];
 const powerName=type=>({freeze:'Freeze',backward:'Backward',shield:'Shield'}[type]||'Power-up');
 function notice(message){const dialog=$('#modal');if(dialog?.open){let status=dialog.querySelector('.race-modal-notice');if(!status){status=document.createElement('p');status.className='race-modal-notice';status.setAttribute('role','alert');$('#modal-body').append(status)}status.textContent=message;return}$('#notice').textContent=message;$('#notice').hidden=false;clearTimeout(noticeTimer);noticeTimer=setTimeout(()=>$('#notice').hidden=true,5000)}
 function modal(html){$('#modal-body').innerHTML=html;if(!$('#modal').open)$('#modal').showModal()}
 function closeModal(){$('#modal').close()}
 function now(){return baseServer+(performance.now()-basePerf)/1000}
 function sync(server,sent=performance.now()){const elapsed=(performance.now()-sent)/1000;baseServer=server+elapsed/2;basePerf=performance.now()}
 async function request(path,data,form=false,signal){
  const options={credentials:'same-origin',cache:'no-store',...(signal?{signal}:{})};const sent=performance.now();
  if(data!==undefined){options.method='POST';options.headers={'X-CSRF-Token':csrf};if(form)options.body=data;else{options.headers['Content-Type']='application/json';options.body=JSON.stringify(data)}}
  const response=await fetch(API+path,options);const result=await response.json().catch(()=>({error:'The server could not complete that request.'}));
  if(result.csrf)csrf=result.csrf;
  if(!response.ok||!result.ok){if(response.status===413)throw Error('The photo is too large. Choose a smaller photo and try again.');if(response.status===401){me=null;disconnect();state=null;lastVersion=-1;if(!document.body.classList.contains('race-startup'))home()}const error=Error(result.error||'Please try again.');error.status=response.status;throw error}
  if(result.state?.server_time)sync(result.state.server_time,sent);
  markOnline();return result;
 }
 async function run(fn){if(busy)return;busy=true;try{await fn()}catch(e){notice(e.message)}finally{busy=false}}
 function nav(name){document.body.classList.remove('under-freeze');view=name;app.scrollTop=0;window.scrollTo(0,0)}
 function home(){nav('home');audio.setMode('menu');app.innerHTML=`<section class="home" aria-label="Bible Race Beta main menu"><div class="home-art" aria-hidden="true"></div><div class="home-actions"><button class="primary" data-go="create">Create room</button><div class="home-row"><button class="gold" data-go="join">Join room</button><button data-go="scores">Check scores</button></div><div class="home-row"><button class="quiet" data-go="rules">How to play</button><button class="quiet" data-go="settings">Sound & settings</button></div><p class="home-account">${me?`Playing as <strong>${esc(me.name)}</strong> <button class="quiet" data-go="logout">Sign out</button>`:`<button class="quiet" data-go="login">Sign in / Create account</button>`}</p>${boot?.developer?'<button class="quiet" data-go="admin">Developer · game accounts</button>':''}</div></section>`}
 function needsAccount(next){if(me){if(!me.has_photo){profilePhoto(next);return}next();return}auth('login',()=>needsAccount(next))}
 // Photos are displayed at 320px on the scoreboard. Resize on the phone so
 // high-resolution camera photos do not exceed the proxy/server upload limit.
 async function prepareSelfie(file){
  if(!file||!file.size)throw Error('Take or select a selfie first.');
  if(file.size>30*1024*1024)throw Error('This photo is too large. Choose a smaller photo.');
  const url=URL.createObjectURL(file);
  let timer;
  try{
   const image=await new Promise((resolve,reject)=>{
    const img=new Image();
    timer=setTimeout(()=>reject(Error('The photo could not be opened. Choose another photo.')),12000);
    img.onload=()=>resolve(img);img.onerror=()=>reject(Error('This photo format could not be opened. Choose a JPEG, PNG or WebP photo.'));
    img.src=url;
   });
   const side=Math.min(image.naturalWidth,image.naturalHeight);
   if(!side)throw Error('The photo is empty. Choose another photo.');
   const canvas=document.createElement('canvas');canvas.width=canvas.height=Math.min(640,side);
   const ctx=canvas.getContext('2d');if(!ctx)throw Error('Could not resize the photo.');
   ctx.fillStyle='#fff';ctx.fillRect(0,0,canvas.width,canvas.height);
   ctx.drawImage(image,(image.naturalWidth-side)/2,(image.naturalHeight-side)/2,side,side,0,0,canvas.width,canvas.height);
   const blob=await new Promise((resolve,reject)=>{
    clearTimeout(timer);timer=setTimeout(()=>reject(Error('Could not prepare the photo. Try another photo.')),12000);
    canvas.toBlob(value=>value?resolve(value):reject(Error('Could not prepare the photo.')),'image/jpeg',.85);
   });
   return blob;
  }finally{clearTimeout(timer);URL.revokeObjectURL(url)}
 }
 async function sendSelfie(path,form){
  if(form.get('consent')!=='true')throw Error('Please agree to the scoreboard selfie notice.');
  const photo=await prepareSelfie(form.get('photo'));
  form.set('photo',photo,'selfie.jpg');
  const controller=new AbortController(),timer=setTimeout(()=>controller.abort(),30000);
  try{return await request(path,form,true,controller.signal)}
  catch(e){if(e.name==='AbortError')throw Error('The upload took too long. Check your connection and try again.');throw e}
  finally{clearTimeout(timer)}
 }
 function profilePhoto(next){
  modal(`<h2>Add your scoreboard selfie</h2><p>You're already signed in as <strong>${esc(me.name)}</strong>. Add a photo for the race scoreboard.</p><form id="photo-form" class="form-stack"><label>Your selfie<input type="file" name="photo" accept="image/*" required></label><label class="check"><input type="checkbox" name="consent" required><span>I agree to show my selfie and name to other Bible Race players on the scoreboard.</span></label><p id="photo-status" class="race-photo-status" role="status" aria-live="polite" hidden></p><button class="primary" type="submit">Save selfie &amp; continue</button></form>`);
  const form=$('#photo-form'),button=form.querySelector('button[type="submit"]'),status=$('#photo-status');
  let sending=false;
  form.onsubmit=async e=>{
   e.preventDefault();if(sending)return;
   if(!form.reportValidity())return;
   sending=true;button.disabled=true;button.textContent='Saving selfie…';status.hidden=false;status.classList.remove('error');status.textContent='Preparing and uploading your selfie…';
   try{
    const data=new FormData(form);data.set('consent','true');
    const result=await sendSelfie('photo',data);
    if(!result.account?.has_photo)throw Error('The selfie was not saved. Please try again.');
    me=result.account;
    if(!form.isConnected)return;
   }catch(error){
    status.classList.add('error');status.textContent=error.message||'Could not save your selfie. Please try again.';return;
   }finally{sending=false;button.disabled=false;button.textContent='Save selfie & continue'}
   closeModal();
   // Invoke the chosen action outside the shared run()/busy lock, so invite
   // lookup and other follow-up requests are not silently dropped.
   try{await next()}catch(error){notice(error.message||'Could not continue. Please try again.')}
  };
 }
 function auth(kind='login',next=()=>home()){
  const registering=kind==='register',recovering=kind==='recover';
  modal(`<h2>${registering?'Meet your fellow racers':recovering?'Recover your account':'Welcome, racer!'}</h2><p class="muted">${registering?'Create your game name and add a selfie for the scoreboard.':recovering?'Use the recovery code you saved when you registered. A developer can also reset your account.':'Your website or Millionaire session is used automatically when you?re already signed in.'}</p><form id="auth-form" class="form-stack">${!registering&&!recovering&&boot.existing_accounts?'<label>Account type<select name="account_type"><option value="race">Bible Race account</option><option value="website">District website ? Pastor / Overseer / Member</option><option value="millionaire">Heaven?s Millionaire account</option></select></label>':''}<label>${registering||recovering?'Your game name':'Username, game name or Player ID'}<input name="name" required maxlength="${registering||recovering?20:100}" autocomplete="username"></label>${recovering?'<label>Recovery code<input name="recovery_code" required autocomplete="off" maxlength="40"></label>':''}<label>${recovering?'New password':'Password'}<input name="password" type="password" required ${registering||recovering?'minlength="3"':''} maxlength="128" autocomplete="${registering||recovering?'new-password':'current-password'}"><span class="muted">${registering||recovering?'At least 3 characters':'Use the password for the selected account.'}</span></label>${registering?'<label>Your selfie<input type="file" name="photo" accept="image/*" required></label><label class="check"><input type="checkbox" name="consent" required><span>I agree to show my selfie and game name to other Bible Race players on the scoreboard.</span></label>':''}<button class="primary" type="submit">${registering?'Create my account':recovering?'Reset password':'Sign in'}</button></form><div class="modal-actions"><button class="quiet" id="auth-switch">${registering||recovering?'I already have an account':'New here? Create an account'}</button>${!registering&&!recovering?'<button class="quiet" id="auth-recover">Forgot password?</button>':''}</div>`);
  $('#auth-switch').onclick=()=>auth(registering||recovering?'login':'register',next);if($('#auth-recover'))$('#auth-recover').onclick=()=>auth('recover',next);
  $('#auth-form').onsubmit=e=>{e.preventDefault();run(async()=>{const form=new FormData(e.target);if(registering)form.set('consent','true');const result=registering?await sendSelfie('register',form):await request(recovering?'recover':'login',Object.fromEntries(form));me=result.account;closeModal();
    if(result.recovery_code){recoveryContinue=()=>run(async()=>{await refreshBoot(false);if(state){accept(state,true);connect()}else next()});modal(`<h2>Save your recovery code</h2><p>This code lets you reset a forgotten password. Save it somewhere you can find it.</p><div class="recovery-code">${esc(result.recovery_code)}</div><div class="modal-actions"><button id="copy-recovery">Copy recovery code</button><button class="primary" id="recovery-done">I saved it · Continue</button></div>`);$('#copy-recovery').onclick=()=>copy(result.recovery_code);$('#recovery-done').onclick=()=>{closeModal();const finish=recoveryContinue;recoveryContinue=null;finish()}}
    else{await refreshBoot(false);if(state){accept(state,true);connect()}else next()}
  })};
 }
 function characterButtons(taken=[]){return `<div class="character-grid" role="group" aria-label="Choose your animal">${boot.characters.map(c=>`<button type="button" class="character" data-character="${c}" aria-pressed="${selected===c}" ${taken.includes(c)?'disabled':''}><img src="${sprite({character:c})}" alt="">${c[0].toUpperCase()+c.slice(1)}</button>`).join('')}</div><p class="selected-character" id="character-label">Your racer: ${esc(selected)}</p>`}
 function bindCharacters(){document.querySelectorAll('[data-character]').forEach(button=>button.onclick=()=>{selected=button.dataset.character;document.querySelectorAll('[data-character]').forEach(b=>b.setAttribute('aria-pressed',String(b===button)));$('#character-label').textContent='Your racer: '+selected;audio.play('character_selected')})}
 function create(){nav('create');app.innerHTML=`<section class="panel"><a class="back-link" href="#" data-go="home">Main menu</a><p class="eyebrow">YOUR FRIENDS. YOUR ADVENTURE.</p><h1>Create a room</h1><form id="create-form"><label>Your racer name<input name="nickname" value="${esc(me.name.slice(0,20))}" required maxlength="20"></label><label>Choose your animal</label>${characterButtons()}<label>Room name<input name="name" placeholder="e.g. Sunday School Racers" required maxlength="40"></label><button class="primary" type="submit">Create room & join the race</button></form></section>`;bindCharacters();$('#create-form').onsubmit=e=>{e.preventDefault();run(async()=>{const result=await request('create',{...Object.fromEntries(new FormData(e.target)),character:selected});accept(result.state,true);connect()})}}
 let roomsLoading=false,approvedShown='';
 function showJoinForm(result,entry){
  if(result.taken.includes(selected))selected=boot.characters.find(c=>!result.taken.includes(c))||selected;
  $('#join-details').innerHTML=`<h2 style="margin-top:24px">${esc(result.name)}</h2><p class="muted">${entry.room_id?'The creator accepted your request. Choose your racer to enter.':'Your room code is valid. Choose your racer to enter.'}</p><form id="join-form" class="form-stack"><label>Your racer name<input name="nickname" value="${esc(me.name.slice(0,20))}" required maxlength="20"></label>${characterButtons(result.taken)}<button class="primary" ${result.taken.length>=8?'disabled':''}>Join this room</button></form>`;
  bindCharacters();$('#join-form').onsubmit=e=>{e.preventDefault();run(async()=>{const result=await request('join',{...entry,character:selected,nickname:new FormData(e.target).get('nickname')});invite='';history.replaceState({},'',location.pathname);accept(result.state,true);connect()})};
 }
 async function refreshRooms(){
  if(view!=='join'||roomsLoading||!$('#room-list'))return;
  roomsLoading=true;
  try{
   const data=await request('rooms');if(view!=='join'||!$('#room-list'))return;
   $('#room-list').innerHTML=data.rooms.length?data.rooms.map(room=>{
    const full=room.joined>=room.capacity,racing=room.status==='playing',status=room.request_status;
    const label=room.is_member?'Your room':racing?'Race in progress':full?'Room full':status==='approved'?'Accepted ? Choose racer':status==='pending'?'Request sent':status==='declined'?'Declined':'Ask to join';
    return `<article class="browse-room"><div class="browse-room-main"><img src="${sprite({character:room.character})}" alt=""><div><h3>${esc(room.name)}</h3><p>Created by <strong>${esc(room.creator)}</strong>${room.host!==room.creator?` ? Host: ${esc(room.host)}`:''}</p><p><strong>${room.joined} / ${room.capacity}</strong> joined ? ${racing?'Racing':'Waiting room'}</p></div></div><button class="${status==='approved'?'primary':'gold'}" data-room-id="${room.id}" data-room-status="${status||''}" ${full||racing||room.is_member||status==='pending'||status==='declined'?'disabled':''}>${label}</button></article>`;
   }).join(''):'<p class="muted empty-rooms">No open rooms yet. Create one and invite your friends!</p>';
   document.querySelectorAll('[data-room-id]').forEach(button=>button.onclick=()=>run(async()=>{
    const room_id=button.dataset.roomId;
    if(button.dataset.roomStatus==='approved')showJoinForm(await request('approved-room/'+room_id),{room_id});
    else{await request('request-join',{room_id});notice('Request sent. The creator can accept or decline.');await refreshRooms()}
   }));
   const approved=data.rooms.find(room=>room.request_status==='approved'&&room.status==='lobby'&&room.joined<8&&!room.is_member);
   if(approved&&!$('#join-form')&&approvedShown!==approved.id){approvedShown=approved.id;showJoinForm(await request('approved-room/'+approved.id),{room_id:approved.id});notice('The creator accepted you. Choose your racer to join!')}
  }catch(e){notice(e.message)}finally{roomsLoading=false}
 }
 function join(code=invite){
  nav('join');approvedShown='';app.innerHTML=`<section class="panel"><a class="back-link" href="#" data-go="home">Main menu</a><p class="eyebrow">THERE?S ROOM FOR YOU</p><h1>Join a room</h1><p class="muted">Have a room code? Enter it to join directly. Otherwise, find a room below and ask its creator to let you in.</p><form id="room-lookup" class="form-stack"><label>Room code<input name="code" value="${esc(code.toUpperCase())}" required maxlength="6" autocapitalize="characters" autocomplete="off"></label><button class="gold">Join with room code</button></form><div id="join-details"></div><section class="room-browser"><h2>Rooms to join</h2><div id="room-list"><p class="muted">Finding rooms?</p></div></section></section>`;
  $('#room-lookup').onsubmit=e=>{e.preventDefault();run(async()=>{const code=new FormData(e.target).get('code').trim().toUpperCase();showJoinForm(await request('room-preview/'+encodeURIComponent(code)),{code})})};
  refreshRooms();if(code){const lookupForm=$('#room-lookup');setTimeout(()=>{if(lookupForm.isConnected)lookupForm.requestSubmit()},0)}
 }
 async function copy(value){try{await navigator.clipboard.writeText(value);notice('Copied!')}catch{modal(`<h2>Copy this link</h2><input id="manual-copy" value="${esc(value)}" readonly><p class="muted">Press and hold the link to copy.</p>`);$('#manual-copy').select()}}
 function lobby(){nav('lobby');audio.setMode('menu');const room=state.room;app.innerHTML=`<section class="panel"><div class="lobby-top"><p class="eyebrow">WAITING ROOM</p><button class="quiet" data-action="leave">Leave room</button></div><h1 class="lobby-name" id="lobby-name"></h1><p class="muted" id="lobby-count"></p><div class="lobby-difficulty" role="status" aria-live="polite"><span>Selected question level</span><strong id="lobby-question-level"></strong></div><div id="lobby-players" class="lobby-players"></div><div id="join-requests"></div><div id="owner-controls"></div><div class="lobby-actions"><button class="primary" id="ready-button"></button><button class="gold" id="start-button" hidden>Start race</button></div><p class="network-label" id="network-label">Connecting</p><section class="chat"><h2>Room chat</h2><div id="chat-log" class="chat-log" role="log" aria-live="polite"></div><form class="chat-form" id="chat-form"><input name="message" aria-label="Message to your room" placeholder="Say hello to your fellow racers…" required maxlength="240" autocomplete="off"><button>Send</button></form></section></section>`;
  $('#ready-button').onclick=()=>act('player_ready',{ready:!state.me.ready});$('#start-button').onclick=()=>start();$('#chat-form').onsubmit=e=>{e.preventDefault();const input=e.target.elements.message;const message=input.value;run(async()=>{await actRequest('lobby_message',{message});input.value=''})};updateLobby();
 }
 function renderLobbyPlayers(room){
  const list=$('#lobby-players'),existing=new Map(Array.from(list.children,n=>[n.dataset.playerId,n]));
  const desired=new Set(room.players.map(p=>p.id));
  for(const node of Array.from(list.children))if(!desired.has(node.dataset.playerId))node.remove();
  const setText=(el,value)=>{if(el.textContent!==value)el.textContent=value};
  room.players.forEach((p,i)=>{
   let card=existing.get(p.id);
   if(!card){
    card=document.createElement('div');card.className='lobby-player';card.dataset.playerId=p.id;
    card.innerHTML='<img alt=""><div><strong></strong><small class="lobby-connection"></small><small class="lobby-readiness"></small></div>';
   }
   // Do not remove/reinsert an unchanged card or restart its image request.
   if(list.children[i]!==card)list.insertBefore(card,list.children[i]||null);
   card.classList.toggle('ready',p.ready);
   const img=card.querySelector('img'),src=sprite(p),name=card.querySelector('strong');
   if(img.getAttribute('src')!==src)img.src=src;
   if(img.alt!==p.character)img.alt=p.character;
   if(name.title!==p.nickname)name.title=p.nickname;
   setText(name,p.nickname+(p.id===state.me.id?' · YOU':''));
   setText(card.querySelector('.lobby-connection'),(p.is_owner?'Room creator · ':'')+(p.connected?'Connected':'Reconnecting'));
   const readiness=card.querySelector('.lobby-readiness');readiness.classList.toggle('ready-label',p.ready);setText(readiness,p.ready?'Ready!':'Getting ready');
  });
 }
 function updateLobby(){const room=state.room;$('#lobby-name').textContent=room.name;$('#lobby-count').textContent=`${room.players.length} / 8 racers · First to Level 20`;
  const difficulty=modes[room.question_mode]||'Question level not set',difficultyLabel=$('#lobby-question-level');if(difficultyLabel.textContent!==difficulty)difficultyLabel.textContent=difficulty;
  renderLobbyPlayers(room);
  const controls=$('#owner-controls');if(room.is_owner){if(!$('#share-room')){controls.innerHTML=`<div class="owner-controls"><div>Invite friends · <strong class="room-code">${esc(room.code)}</strong></div><div class="invite-row"><input id="invite-url" readonly aria-label="Unique room invitation link"><button id="copy-room" aria-label="Copy invitation link">Copy</button></div><button class="gold" id="share-room">Share room</button><label>Question level<select id="question-mode">${Object.entries(modes).map(([key,label])=>`<option value="${key}">${label}</option>`).join('')}</select></label></div>`;$('#copy-room').onclick=()=>copy($('#invite-url').value);$('#share-room').onclick=async()=>{const url=$('#invite-url').value;try{if(navigator.share)await navigator.share({title:'Bible Race (Beta)',text:`Join ${state.room.name} and race with me!`,url});else await copy(url)}catch(e){if(e.name!=='AbortError')await copy(url)}};$('#question-mode').onchange=e=>act('set_question_mode',{question_mode:e.target.value})}$('#invite-url').value=new URL(room.invite_path,location.origin).href;$('#question-mode').value=room.question_mode}else controls.innerHTML='';
  const requests=$('#join-requests');
  const requestMarkup=room.is_owner&&room.join_requests?.length?`<section class="join-request-panel"><h2>Requests to join</h2>${room.join_requests.map(r=>`<div class="request-row"><img src="${r.photo}" alt=""><strong>${esc(r.name)}</strong><div><button class="primary" data-review="${r.id}" data-accept="true">Accept</button><button class="quiet" data-review="${r.id}" data-accept="false">Decline</button></div></div>`).join('')}</section>`:'';if(requests.dataset.markup!==requestMarkup){requests.dataset.markup=requestMarkup;requests.innerHTML=requestMarkup}
  requests.querySelectorAll('[data-review]').forEach(button=>button.onclick=()=>run(async()=>{const result=await request('review-join',{request_id:button.dataset.review,accept:button.dataset.accept==='true'});accept(result.state)}));
  $('#start-button').hidden=!room.is_owner;$('#start-button').disabled=room.players.filter(p=>p.ready&&p.connected).length<2;$('#ready-button').textContent=state.me.ready?'Ready! · Tap to undo':"I’m ready";
  const log=$('#chat-log'),nearBottom=log.scrollHeight-log.scrollTop-log.clientHeight<40;const html=room.chat.map(m=>`<p class="chat-line"><strong>${esc(m.nickname)}</strong> ${esc(m.message)}</p>`).join('');if(log.innerHTML!==html){log.innerHTML=html;if(nearBottom)log.scrollTop=log.scrollHeight}$('#network-label').textContent=network;
 }
 function start(){const excluded=state.room.players.filter(p=>!p.ready||!p.connected);if(excluded.length){modal(`<h2>Start with ready racers?</h2><p>These players will be removed from this race: ${excluded.map(p=>esc(p.nickname)).join(', ')}.</p><button id="start-confirm" class="primary wide">Start with ready players</button>`);$('#start-confirm').onclick=()=>{closeModal();act('start_match',{exclude_players:excluded.map(p=>p.id)})}}else act('start_match')}
 async function actRequest(action,extra={}){if(leavingRoom||!state)return;const room=state.room.id,pid=state.me.id,match=state.room.match;const result=await request('action',{action,match_id:match?.id,round_id:match?.round_id,...extra});if(leavingRoom||state?.room?.id!==room||state?.me?.id!==pid)return;if(result.state)accept(result.state);else{state=null;lastVersion=-1;disconnect();home();if(result.notice)notice(result.notice)}}
 async function leaveRoom(){
  if(leavingRoom||!state)return;
  const room=state.room.id;leavingRoom=true;
  const buttons=[...document.querySelectorAll('[data-action="leave"]')];for(const b of buttons){b.disabled=true;b.textContent='Leaving…'}
  const controller=new AbortController(),timer=setTimeout(()=>controller.abort(),10000);
  try{
   try{await request('action',{action:'leave',room_id:room},false,controller.signal)}catch(error){if(error.status!==404)throw error}
   state=null;lastVersion=-1;targetPower=null;powerPending=null;invite='';disconnect();history.replaceState({},'',location.pathname);home();
  }catch(error){notice(error.name==='AbortError'?'Could not confirm that you left. Tap Leave again to retry.':error.message||'Could not leave the room. Please retry.');for(const b of buttons){b.disabled=false;b.textContent='Leave room'}}
  finally{clearTimeout(timer);leavingRoom=false}
 }
 function act(action,extra={}){run(()=>actRequest(action,extra))}
 function race(){nav('race');railKey='';app.innerHTML=`<section class="race-screen"><div class="race-hud"><div><div class="level-hud" id="level-hud"></div><div class="match-hud">Match <strong id="match-clock"></strong></div></div><button class="quiet" id="race-sound" aria-label="Sound settings">♫</button><button class="quiet" data-action="leave">Leave</button></div><div class="race-stage" id="race-stage"><section id="question-dock" class="question-dock" aria-live="polite" hidden></section><div id="finish-gate" class="finish-gate" hidden></div><div class="zone-label" id="zone-label"></div><strong id="map-phase-clock" class="phase-clock map-phase-clock" aria-label="Phase countdown" hidden></strong><div class="powers" id="powers"></div><div id="track"></div><div class="opponents" id="opponents" aria-label="Other racers and power-up targets"></div><div id="power-notifications" class="power-notifications" role="status" aria-live="polite" aria-atomic="false" hidden></div></div><div class="answers" id="answers"></div><div class="answer-status" id="answer-status" role="status"></div><section class="round-reveal" id="round-reveal" aria-live="polite" hidden></section></section>`;$('#race-sound').onclick=settings;updateRace(true)}
 function canChoosePower(m,p){return m.phase==='powerups'&&!p.choice&&!powerPending&&isOnline()&&now()<Math.min(m.phase_deadline,m.deadline)}
 function powerRoundKey(m){return m.id+':'+m.round_id}
 function resetPowerRound(m){
  const key=powerRoundKey(m);
  if(powerRound!==key){powerRound=key;targetPower=null;powerPending=null;powerError=''}
  if(m.phase!=='powerups'){targetPower=null;powerPending=null;powerError=''}
  if(state.me.choice){targetPower=null;powerError=''}
 }
 async function submitPower(type,target){
  const m=state?.room?.match,p=state?.me;
  if(!m||!p||!canChoosePower(m,p)||!p.inventory[type])return;
  if(type!=='shield'&&!state.room.players.some(o=>o.id===target&&o.id!==p.id))return;
  const token={round:powerRoundKey(m),type,target:type==='shield'?p.id:target};
  powerPending=token;powerError='';renderPowerControls();renderPowerNotifications();
  // Do not drop a time-sensitive power-up due to an unrelated UI busy lock.
  // The server still validates the official round and deadline.
  try{
   const result=await request('action',{action:'powerup_selected',match_id:m.id,round_id:m.round_id,type,...(type==='shield'?{}:{target})});
   if(result.state&&state?.room?.match?.id===m.id&&view==='race')accept(result.state);
   if(state?.me?.choice?.type===type)audio.play('powerup_selected',token.round+':selected');
  }catch(error){
   if(powerPending===token&&state?.room?.match?.phase==='powerups'&&!state.me.choice)powerError=error.message||'Could not select power-up. Try again.';
  }finally{
   if(powerPending===token)powerPending=null;
   if(view==='race'&&state?.room?.match){renderPowerControls();renderPowerNotifications();renderAnswers()}
  }
 }
 function choosePower(type){
  const m=state.room.match,p=state.me;if(!canChoosePower(m,p)||!p.inventory[type])return;
  powerError='';
  if(type==='shield'){submitPower(type,p.id);return}
  targetPower=targetPower===type?null:type;
  renderPowerControls();renderPowerNotifications();renderAnswers();
 }
 function renderPowerControls(){
  const room=state.room,m=room.match,p=state.me,powers=$('#powers'),opponents=$('#opponents');
  if(!powers||!opponents)return;
  if(!powers.querySelector('[data-power]')){
   powers.innerHTML=powerTypes.map(type=>`<button type="button" class="power" data-power="${type}" aria-label="${powerName(type)}"><img src="${ASSETS}powerups/icons/${type}_icon.webp" alt=""><span class="power-count">1</span>${type}</button>`).join('')+`<div class="power-counter"><span>NEXT REFILL</span><strong id="refill-count"></strong><span>CORRECT</span></div><div class="power-counter"><span>MISSED</span><strong id="missed-count"></strong></div>`;
   powers.querySelectorAll('[data-power]').forEach(b=>b.onclick=()=>choosePower(b.dataset.power));
  }
  const others=room.players.filter(o=>o.id!==p.id),nextRail=JSON.stringify(others.map(o=>[o.id,o.nickname,o.character,o.photo]));
  // Keep the actual DOM button nodes in place through frequent state updates.
  if(railKey!==nextRail||opponents.children.length!==others.length){
   railKey=nextRail;
   opponents.innerHTML=others.map(o=>`<button type="button" class="opponent" data-target="${esc(o.id)}"><span class="face"><img class="op-animal" src="${sprite(o)}" alt="">${o.photo?`<img class="op-selfie" src="${esc(o.photo)}" alt="">`:''}</span><span class="op-label"><span class="op-name">${esc(o.nickname)}</span><small class="op-level"></small></span></button>`).join('');
   opponents.querySelectorAll('[data-target]').forEach(b=>{
    b.onclick=()=>{if(targetPower)submitPower(targetPower,b.dataset.target)};
    const photo=b.querySelector('.op-selfie');if(photo)photo.addEventListener('error',()=>photo.remove(),{once:true});
   });
  }
  const open=canChoosePower(m,p),ownEffect=(m.effects||[]).find(e=>e.source===p.id);
  const setText=(el,value)=>{if(el&&el.textContent!==value)el.textContent=value};
  for(const b of powers.querySelectorAll('[data-power]')){
   const type=b.dataset.power,confirmed=p.choice?.type===type,aiming=open&&targetPower===type,pending=powerPending?.type===type;
   b.classList.toggle('used',!p.inventory[type]&&!confirmed);
   b.classList.toggle('power-aiming',aiming);b.classList.toggle('power-pending',pending);
   b.classList.toggle('power-confirmed',confirmed);
   b.classList.toggle('power-blocked',confirmed&&!!ownEffect?.blocked);
   b.setAttribute('aria-pressed',String(confirmed||aiming));b.disabled=!open||!p.inventory[type];
   b.setAttribute('aria-label',powerName(type)+(confirmed?' selected':pending?' sending':aiming?' choose a target':p.inventory[type]?' available':' used'));
   setText(b.querySelector('.power-count'),p.inventory[type]?'1':'0');
  }
  setText($('#refill-count'),(p.correct%5)+' / 5');setText($('#missed-count'),(p.unanswered%3)+' / 3');
  for(const b of opponents.querySelectorAll('[data-target]')){
   const o=others.find(o=>o.id===b.dataset.target);if(!o)continue;
   const aiming=open&&!!targetPower,queued=p.choice?.target===o.id,pending=powerPending?.target===o.id;
   const hit=ownEffect?.target===o.id&&!ownEffect.blocked,blocked=ownEffect?.target===o.id&&ownEffect.blocked;
   const incoming=(m.effects||[]).some(e=>e.source===o.id&&e.target===p.id&&!e.blocked);
   b.disabled=!aiming;
   b.classList.toggle('targetable',aiming);b.classList.toggle('target-pending',pending);
   b.classList.toggle('target-confirmed',queued&&!blocked);b.classList.toggle('target-hit',hit);
   b.classList.toggle('target-blocked',!!blocked);b.classList.toggle('target-attacker',incoming);
   b.classList.toggle('offline',!o.connected);
   b.setAttribute('aria-label',o.nickname+', Level '+o.level+(aiming?', tap to use '+powerName(targetPower):queued?', selected target':''));
   setText(b.querySelector('.op-level'),'Lv '+o.level+(o.frozen?' ❄':o.shield?' ◇':''));
  }
 }
 function powerPrompt(m,p,players){
  const name=id=>players.find(o=>o.id===id)?.nickname||'an opponent';
  if(!isOnline())return {kind:'danger',text:'Reconnecting… Power-ups are temporarily disabled.'};
  if(powerError)return {kind:'danger',text:powerError};
  if(p.choice&&p.choice.type!=='skip')return {kind:'success',text:p.choice.type==='shield'?'Shield selected · activates when timer ends':powerName(p.choice.type)+' selected · '+name(p.choice.target)};
  if(powerPending)return {kind:'info',text:'Sending '+powerName(powerPending.type)+'…'};
  if(targetPower)return {kind:'info',text:'Tap a shaking player to use '+powerName(targetPower)};
  return {kind:'info',text:'Choose a power-up, then tap an opponent.'};
 }
 function powerMessages(m,p,players){
  const messages=[],name=id=>players.find(o=>o.id===id)?.nickname||'A racer';
  for(const e of m.effects||[]){
   const key=[e.source,e.target,e.type,e.blocked].join(':');
   if(e.target===p.id&&e.source!==p.id){
    if(e.blocked)messages.push({key,kind:'shield',text:'Your Shield blocked '+name(e.source)+"'s "+powerName(e.type)+'!'});
    else messages.push({key,kind:'danger',text:name(e.source)+(e.type==='freeze'?' froze you!':' pushed you backward!')});
   }else if(e.source===p.id){
    if(e.type==='shield')messages.push({key,kind:'shield',text:'Your Shield is active!'});
    else if(e.blocked)messages.push({key,kind:'shield',text:name(e.target)+' blocked your '+powerName(e.type)+'!'});
    else messages.push({key,kind:'success',text:e.type==='freeze'?'You froze '+name(e.target)+'!':'You pushed '+name(e.target)+' backward!'});
   }
  }
  return messages;
 }
 function renderPowerNotifications(){
  const box=$('#power-notifications');if(!box||!state?.room?.match)return;
  const m=state.room.match,p=state.me,round=powerRoundKey(m);
  if(toastRound!==round){toastRound=round;shownPowerToasts.clear();box.replaceChildren();box.hidden=true}
  // Only new server-confirmed events create a toast. Repeated socket/poll
  // snapshots and question transitions must not restart its lifetime.
  if(!['effects','question'].includes(m.phase))return;
  for(const msg of powerMessages(m,p,state.room.players)){
   if(shownPowerToasts.has(msg.key))continue;
   shownPowerToasts.add(msg.key);
   const toast=document.createElement('div');toast.className='power-note '+msg.kind;toast.textContent=msg.text;
   box.append(toast);box.hidden=false;
   setTimeout(()=>{
    if(!toast.isConnected)return;
    toast.classList.add('toast-leaving');
    setTimeout(()=>{toast.remove();if(!box.children.length)box.hidden=true},250);
   },3500);
  }
 }
 function updateRace(force=false){
  const room=state.room,m=room.match,p=state.me,key=m.id+':'+m.round_id+':'+m.phase;
  $('.race-screen').dataset.phase=m.phase;
  resetPowerRound(m);
  document.body.classList.toggle('under-freeze',p.frozen&&['effects','question'].includes(m.phase));
  audio.setMode('race',{id:m.id,startedAt:m.started_at,now});$('#level-hud').textContent=`Level ${p.level} / 20`;
  if(key!==phaseKey||force){phaseKey=key;renderQuestion();phaseAudio(m)}
  renderPowerControls();renderPowerNotifications();renderAnswers();layoutTrack();renderGate();updateClocks();
 }
 function renderRoundCelebration(){
  const m=state.room.match,panel=$('#round-reveal');panel.hidden=m.phase!=='reveal';if(panel.hidden)return;
  const correct=[],missed=[],neutral=[];
  for(const result of m.results||[]){const p=state.room.players.find(p=>p.id===result.player_id);if(!p)continue;
   if(result.status==='correct')correct.push(`<div class="round-racer"><div class="winner-portrait"><img src="${sprite(p,'happy')}" alt="${esc(p.nickname)} celebrating"></div><div class="winner-callout"><strong>Correct!</strong><b>${esc(p.nickname)}</b><small>+1 level</small></div></div>`);
   else if(['wrong','unanswered'].includes(result.status)){const change=result.to-result.after_attack;missed.push(`<div class="round-racer"><img src="${sprite(p,'sad')}" alt=""><b>${esc(p.nickname)}</b><small>${result.status==='wrong'?'Wrong':'No answer'} · ${change>0?'+':''}${change} level</small></div>`)}
   else neutral.push(`${esc(p.nickname)}: ${result.status==='frozen'?'Frozen · no penalty':'Not asked'}`);
  }
  const q=m.question,explanation=(q.explanation||'').trim(),brief=explanation.length>240?explanation.match(/^.{1,220}?[.!?](?=\s|$)/u)?.[0]||explanation.slice(0,220)+'…':explanation;
  panel.dataset.correct=String(correct.length);
  const markup=`<div class="round-correct-results" tabindex="0" role="region" aria-label="Players who answered correctly"><div class="round-winners" data-count="${correct.length}">${correct.join('')}</div></div><section class="round-answer-panel"><span class="victory-trophy" role="img" aria-label="Victory trophy">🏆</span><div class="round-answer-copy"><span class="round-caption">Correct Answer</span><h2>${'ABCD'[q.correct_index]}. ${esc(q.options[q.correct_index])}</h2>${brief?`<p>${esc(brief)}</p>`:''}<small class="round-reference">${esc(q.reference||'')}</small>${correct.length?'':'<small>No correct answers this question</small>'}</div></section><div class="round-other-results" tabindex="0" role="region" aria-label="Other player results">${missed.length?`<div class="round-misses">${missed.join('')}</div>`:''}${neutral.length?`<p class="neutral-results">${neutral.join(' · ')}</p>`:''}</div>`;
  const signature=m.id+':'+m.round_id+':'+markup;
  if(panel.dataset.celebrationSignature!==signature){panel.dataset.celebrationSignature=signature;panel.innerHTML=markup}
  requestAnimationFrame(fitRoundCelebration);
 }
 function fitRoundCelebration(){const panel=$('#round-reveal');if(!panel||panel.hidden)return;const region=panel.querySelector('.round-correct-results'),winners=panel.querySelector('.round-winners'),count=Number(panel.dataset.correct);if(!count)return;const small=panel.clientWidth<640,columns=count<=2?count:count<=4?(small?2:count):4,rows=Math.ceil(count/columns),height=Math.max(38,Math.min(count<=2?155:count<=4?110:small?64:90,(region.clientHeight-26-(rows-1)*10)/rows));winners.style.setProperty('--celebration-columns',columns);winners.style.setProperty('--celebration-card-height',height+'px')}
 function renderGate(){const m=state.room.match,gate=$('#finish-gate');gate.hidden=m.phase!=='gate_walk';$('#race-stage').classList.toggle('showing-gate',!gate.hidden);if(gate.hidden)return;
  if(gate.dataset.match===m.id)return;gate.dataset.match=m.id;
  const winners=state.room.players.filter(p=>p.level===20&&p.rank===1),elapsed=Math.max(0,(now()-(m.gate_walk_started_at||now()))*1000);
  gate.innerHTML=`<strong>Through the gates!</strong><div class="gate-walkers">${winners.map((p,i)=>`<div class="gate-walker" style="--walk-lane:${i-(winners.length-1)/2};--walk-delay:-${elapsed}ms"><img src="${sprite(p,'turning')}" alt="${esc(p.nickname)} entering the destination"></div>`).join('')}</div>`;
 }
 function renderQuestion(){const m=state.room.match,q=m.question,p=state.me,dock=$('#question-dock');let content='';
  dock.hidden=['powerups','effects','reveal'].includes(m.phase);
  $('#map-phase-clock').hidden=!dock.hidden;
  if(dock.hidden){dock.innerHTML='';renderRoundCelebration();return}
  if(m.phase==='question')content=`<p class="question-text">${esc(q.question)}</p>`;
  else if(['reveal','movement','gate_walk'].includes(m.phase)&&q)content=`<p class="question-text">${m.phase==='gate_walk'?'The finish line is yours!':`${'ABCD'[q.correct_index]} · ${esc(q.options[q.correct_index])}`}</p>`;
  const label=m.phase==='question'?q.category:m.phase==='reveal'?'Answer revealed':m.phase==='movement'?'Moving along the road':m.phase==='gate_walk'?'The finish line':'Get ready';
  dock.innerHTML=`<div class="phase-line"><span>${esc(label)}</span><strong class="phase-clock" id="phase-clock"></strong></div>${content}`;renderRoundCelebration();
 }
 function renderAnswers(){const m=state.room.match,q=m.question,p=state.me,open=m.phase==='question',revealed=q&&Number.isInteger(q.correct_index),container=$('#answers');const intermission=['powerups','effects'].includes(m.phase),status=$('#answer-status');
  const frozen=open&&p.frozen;
  status.hidden=intermission||frozen;
  container.hidden=false;
  if(m.phase==='effects'){
   if(container.dataset.phase!=='effects'){container.dataset.phase='effects';container.innerHTML='';}
   return;
  }
  if(intermission){
   const power=m.phase==='powerups';
   const prompt=power?powerPrompt(m,p,state.room.players):{kind:'info',text:'Get ready for your question…'};
   if(container.dataset.phase!==m.phase){
    container.dataset.phase=m.phase;
    container.innerHTML=`<section class="power-phase-panel"><h2>POWER-UP TIME!</h2><p class="power-phase-message" id="power-phase-message"></p><p class="power-phase-help">Choose one power-up, or save it for later.</p><p class="power-phase-help">Your selection takes effect when the countdown ends.</p></section>`;
   }
   const message=$('#power-phase-message');if(message.textContent!==prompt.text)message.textContent=prompt.text;
   message.className='power-phase-message '+prompt.kind;
   const timer=$('#map-phase-clock');timer.textContent=Math.max(0,Math.ceil(m.phase_deadline-now()))+' sec';
   return;
  }
  if(frozen){
   const key=m.id+':'+m.round_id+':'+p.character;
   if(container.dataset.phase!=='frozen'||container.dataset.frozenKey!==key){
    container.dataset.phase='frozen';container.dataset.frozenKey=key;
    container.innerHTML=`<section class="frozen-answer-panel" role="status"><img class="frozen-answer-hero" src="${sprite(p,'frozen')}" alt="Your racer is frozen"><div class="frozen-answer-copy"><strong>YOU'RE FROZEN!</strong><span>This question won't count as missed.</span></div></section>`;
   }
   return;
  }
  container.dataset.phase=m.phase;
  const options=q?.options||['Your question is coming…','Get ready to answer','Everyone gets the same question','First to Level 20 wins'];
  const html=options.map((answer,i)=>`<button class="answer ${p.answer?.choice===i?'selected':''} ${revealed&&q.correct_index===i?'correct':revealed&&p.answer?.choice===i?'wrong':''}" data-answer="${i}" ${!open||p.frozen||!isOnline()||now()>=m.phase_deadline?'disabled':''}><b>${'ABCD'[i]}</b><span>${esc(answer)}</span></button>`).join('');if(container.innerHTML!==html){container.innerHTML=html;container.querySelectorAll('[data-answer]').forEach(button=>button.onclick=()=>{audio.play('answer_selected');act('submit_answer',{choice:Number(button.dataset.answer)})})}
  $('#answer-status').textContent=!isOnline()?'Reconnecting… Answers are disabled.':open?p.frozen?'Frozen · no missed-answer penalty':p.answer?'Answer saved · You can change it until time runs out.':'Tap an answer to save it.':m.phase==='powerups'?p.choice?`${p.choice.type} locked in!`:targetPower?`Choose an opponent for ${targetPower}.`:'Power-ups resolve together when the timer ends.':m.phase==='movement'?'Your race continues…':'';
 }
 function layoutTrack(){if(view!=='race')return;const stage=$('#race-stage'),track=$('#track'),p=state.me,m=state.room.match;const zone=zoneFor(p.level),env=envs[zone],g=guides[zone],w=stage.clientWidth,h=stage.clientHeight,portrait=window.matchMedia('(max-width:699px) and (orientation:portrait)').matches,coverW=Math.max(w,h*1672/941),imgW=portrait?Math.min(coverW,w*1.55):coverW,imgH=portrait&&imgW<coverW?h:imgW*941/1672,cropX=(imgW-w)/2,cropY=(imgH-h)/2;
  // Keep the existing map viewport; reduce horizontal cropping on phones only.
  stage.style.backgroundSize=portrait?`${imgW}px ${imgH}px`:'';
  // The question overlays the fixed map. Position only the side controls beneath its actual bottom edge.
  const dock=$('#question-dock');
  if(portrait){const stageTop=stage.getBoundingClientRect().top;const dockBottom=dock&&!dock.hidden?dock.getBoundingClientRect().bottom-stageTop:0;stage.style.setProperty('--side-top',Math.max(8,Math.ceil(dockBottom)+6)+'px')}
  else stage.style.removeProperty('--side-top');
  const file=ASSETS+'backgrounds/'+env.file;if(stage.dataset.zone!==String(zone)){stage.style.backgroundImage=`url('${file}')`;stage.dataset.zone=zone;audio.play(['enter_pastures','enter_wilderness','enter_mountains','enter_destination'][zone],m.id+':zone:'+zone+':'+m.round_id)}$('#zone-label').textContent=`${env.name} · ${env.min}–${env.max}`;
  const rail=$('#opponents').getBoundingClientRect(),powers=$('#powers').getBoundingClientRect(),rect=stage.getBoundingClientRect(),top=Math.max(g[0],(cropY+42)/imgH),bottom=Math.min(g[1],(cropY+h-18)/imgH),band=(bottom-top)/(env.max-env.min+1);
  const bounds=y=>{const t=Math.max(0,Math.min(1,(y-g[0])/(g[1]-g[0])));return [Math.max((g[2]+(g[4]-g[2])*t)*imgW-cropX,powers.right-rect.left+8),Math.min((g[3]+(g[5]-g[3])*t)*imgW-cropX,rail.left-rect.left-8)]};
  const visible=state.room.players.filter(x=>zoneFor(x.level)===zone),ids=new Set(visible.map(x=>x.id));track.querySelectorAll('.runner').forEach(el=>{if(!ids.has(el.dataset.id))el.remove()});track.querySelectorAll('.level-marker').forEach(el=>el.remove());
  for(let level=env.min;level<=env.max;level++){const y=top+band*(env.max-level),center=y+band*.5,[left]=bounds(center),marker=document.createElement('span');marker.className='level-marker';marker.textContent=level===0?'START':level===20?'20 ★':String(level);marker.style.cssText=`left:${left}px;top:${center*imgH-cropY}px`;track.append(marker);
   const group=visible.filter(x=>x.level===level),n=group.length;if(!n)continue;const depth=.62+.38*((center-g[0])/(g[1]-g[0])),[l,r]=bounds(y+band*.87),avail=Math.max(15,(r-l)*.93),preferred=Math.min(w*(portrait?.12:.17),band*imgH*(portrait?.95:1.12))*depth,single=Math.min(preferred,avail/(n*.86+.14)),two=n>=4&&single<preferred*.84,front=two?Math.ceil(n/2):n;
   group.forEach((racer,k)=>{const back=two&&k<front,count=two?(back?front:n-front):n,idx=two?(back?k:k-front):k,foot=two?(back?.48:.98):.87,py=y+band*foot,[bl,br]=bounds(py),available=Math.max(12,(br-bl)*.93);let size=Math.min(preferred,available/(count*.86+.14));if(two)size=Math.min(size,band*imgH*.7*depth);size=Math.max(8,size);const step=count>1?Math.max(0,Math.min(size*1.13,(available-size)/(count-1))):0,x=(bl+br)/2+(idx-(count-1)/2)*step;let node=track.querySelector(`.runner[data-id="${racer.id}"]`);if(!node){node=document.createElement('div');node.dataset.id=racer.id;node.innerHTML='<img class="sprite" alt=""><span class="name-tag"></span>';track.append(node)}const result=m.results?.find(r=>r.player_id===racer.id),moving=['movement','gate_walk'].includes(m.phase),pose=racer.frozen?'frozen':moving?'running':m.phase==='reveal'?result?.status==='correct'?'happy':result?.status==='wrong'?'sad':'idle':'idle';node.className=`runner ${racer.id===p.id?'self':''} ${racer.frozen?'frozen':''} ${racer.shield?'protected':''} ${moving?'running':''}`;const position=`left:${x}px;top:${py*imgH-cropY}px;--size:${size}px;--z:${Math.round(py*1000)};`;if(node.dataset.position!==position){node.dataset.position=position;node.style.cssText=position}const image=node.querySelector('img');if(image.getAttribute('src')!==sprite(racer,pose))image.src=sprite(racer,pose);image.alt=racer.nickname;node.querySelector('.name-tag').textContent=racer.id===p.id?'YOU':racer.nickname;if(racer.frozen&&!node.querySelector('.ice-spark'))node.insertAdjacentHTML('beforeend','<span class="ice-spark ice-left">&#10052;</span><span class="ice-spark ice-right">&#10052;</span>');if(!racer.frozen)node.querySelectorAll('.ice-spark').forEach(e=>e.remove());
   });
  }
 }
 function phaseAudio(m){if(lastMatch!==m.id){lastMatch=m.id;seenEffects.clear()}const key=m.id+':'+m.round_id+':'+m.phase;if(seenEffects.has(key))return;seenEffects.add(key);if(m.phase==='powerups')audio.play('powerup_window_open',key);if(m.phase==='question')audio.play('question_appear',key);if(m.phase==='effects'){for(const e of m.effects){if(e.source!==state.me.id&&e.target!==state.me.id)continue;audio.play(e.blocked?'shield_block':e.type==='freeze'?'freeze_launch':e.type==='backward'?'backward_launch':'shield_activate',key+':'+e.source)}}if(m.phase==='reveal'){const result=m.results?.find(r=>r.player_id===state.me.id);audio.play(result?.status==='correct'?'correct_answer':result?.status==='wrong'?'wrong_answer':'answer_reveal',key);if(state.me.refreshed_powerup)notice(`${state.me.refreshed_powerup} restored!`)}if(m.phase==='movement')audio.play('move_forward',key)}
 function updateClocks(){if(view!=='race'||!state?.room.match)return;const m=state.room.match,remaining=Math.max(0,Math.ceil(m.deadline-now())),seconds=Math.max(0,Math.ceil(m.phase_deadline-now()));$('#match-clock').textContent=`${Math.floor(remaining/60)}:${String(remaining%60).padStart(2,'0')}`;for(const timer of [$('#phase-clock'),$('#map-phase-clock')])if(timer&&!timer.hidden){const value=`${seconds} sec`;if(timer.textContent!==value)timer.textContent=value}$('#question-dock').classList.toggle('urgent',m.phase==='question'&&seconds<=5);$('#map-phase-clock')?.classList.toggle('power-clock-urgent',m.phase==='powerups'&&seconds<=2);if(now()>=m.phase_deadline)document.querySelectorAll('[data-answer],[data-power],[data-target]').forEach(b=>b.disabled=true);else if(m.phase==='powerups')renderPowerControls();const key=m.round_id+':'+m.phase+':'+seconds;if(key!==tickKey){tickKey=key;if(seconds>0&&seconds<=5&&isOnline())audio.play(m.phase==='powerups'?'powerup_countdown':m.phase==='question'?'timer_urgent':'',key)}}
 function results(){nav('results');audio.setMode('menu');const room=state.room,m=room.match,winners=room.players.filter(p=>m.winners.includes(p.id)),first=winners[0];app.innerHTML=`<section class="panel"><div class="results-hero"><p class="eyebrow">THOSE WHO ENDURE SHALL WIN</p><div class="winner-portraits">${winners.map(p=>`<figure><img src="${sprite(p,'happy')}" alt="${esc(p.character)}"><figcaption>${esc(p.nickname)}</figcaption></figure>`).join('')}</div><h1 class="results-title">${!winners.length?'Race completed!':winners.length>2?'Shared victory!':`${winners.map(p=>esc(p.nickname)).join(' & ')} ${winners.length>1?'share the victory!':'wins!'}`}</h1><p>${m.reason==='time_limit'?'Match time ended':m.reason==='finish_line'?'The finish line is yours!':m.reason==='question_bank_exhausted'?'All available questions completed':'Race ended by the room creator'}</p></div><div class="score-list">${[...room.players].sort((a,b)=>a.rank-b.rank).map(p=>`<div class="score-row"><b>#${p.rank}</b><img src="${p.photo}" alt="${esc(p.nickname)}"><div><strong>${esc(p.nickname)}${p.id===state.me.id?' · YOU':''}</strong><p>Level ${p.level} / 20 · ${p.correct} correct · ${p.wrong} wrong<br>${p.unanswered} missed · ${p.powerups_used} power-ups used</p></div></div>`).join('')}</div><div class="modal-actions">${room.is_owner?'<button class="primary" data-action="play_again">Play again</button><button data-action="return_lobby">Return to waiting room</button>':'<p class="muted">Your room creator can start a rematch or return everyone to the waiting room.</p>'}<button class="quiet" data-action="leave">Main menu</button><button class="quiet" data-go="scores">Check scores</button></div></section>`;audio.play(m.winners.includes(state.me.id)?'victory':'defeat',m.id+':finished');if(!audio.settings.reduced){const layer=document.createElement('div');layer.className='confetti';layer.innerHTML=Array.from({length:45},(_,i)=>`<i style="--x:${(i*37)%100}%;--d:${(i%7)*.12}s;--c:${['#ffe077','#65daca','#f392b0'][i%3]}"></i>`).join('');document.body.append(layer);setTimeout(()=>layer.remove(),5000)}}
 async function scores(){const data=await request('scores');nav('scores');app.innerHTML=`<section class="panel"><a class="back-link" href="#" data-go="${state?'return':'home'}">${state?'Return to your room':'Main menu'}</a><p class="eyebrow">FRIENDLY COMPETITION</p><h1>Race scoreboard</h1><p class="muted">Completed races only. Ranked by wins, best level, then total correct answers. Shared winners each receive a win.</p><div class="score-list">${data.players.length?data.players.map((p,i)=>`<div class="score-row"><b>${i+1}</b><img src="${p.photo}" alt="${esc(p.name)}"><div><strong>${esc(p.name)}</strong><p>${p.wins} wins · ${p.games} races · Best level ${p.best_level}<br>${p.correct} correct answers</p></div></div>`).join(''):'<p>Your first race is waiting. Complete a race to appear here!</p>'}</div><h2>Your recent races</h2>${data.history.map(h=>`<div class="history-item"><strong>${esc(h.room_name)}</strong><br>#${h.rank} · Level ${h.level} · ${h.correct} correct<br><span class="muted">${new Date(h.finished_at*1000).toLocaleString()}</span></div>`).join('')||'<p class="muted">No completed races yet.</p>'}</section>`}
 function rules(){modal('<h2>How to race</h2><p>Race with 2–8 friends from Level 0 to Level 20. You all get the same Bible question and 20 seconds to answer.</p><p><strong>Correct: +1 level.</strong> Wrong: −1 level. Every third missed question costs one level. You can change your answer before time runs out. Nobody goes below Level 0.</p><p>Before each question, you have 5 seconds to choose a power-up. Freeze stops an opponent answering once. Backward pushes them back one level. Shield blocks every incoming attack for that question. Choose an opponent on the right to attack.</p><p>Every 5 correct answers restores one spent power-up. Frozen questions do not count as missed.</p><p>First to Level 20 wins after movement resolves. The match lasts up to 30 minutes. Ties use level, then correct answers, then fewest missed questions. Equal records share victory. Answer speed earns no extra points.</p>')}
 function settings(){const s=audio.settings;modal(`<h2>Sound & settings</h2><p class="muted">Settings affect this phone. The multiplayer clock keeps running. On iPhone, use the hardware volume buttons if background music volume does not respond; setting music to zero turns it off.</p><div class="settings-grid">${['master','music','effects'].map(k=>`<label>${{master:'Master volume',music:'Background music',effects:'Sound effects'}[k]}<input type="range" data-setting="${k}" min="0" max="1" step=".05" value="${s[k]}"></label>`).join('')}${[['muted','Mute all sounds'],['ticking','Countdown sounds'],['reduced','Reduce motion'],['vibration','Vibration (where available)']].map(([k,label])=>`<label class="check"><input type="checkbox" data-setting="${k}" ${s[k]?'checked':''}>${label}</label>`).join('')}<button id="enable-audio">${audio.enabled?'Sound is enabled':'Enable sound on this phone'}</button>${state?.room.is_owner&&state?.room.status==='playing'?'<button class="danger" id="end-race">End this race</button>':''}${boot?.developer?'<hr><h3>Administrator</h3><button class="danger" id="reset-game">Reset Bible Race records</button><p class="muted">Clear question history and scores. Accounts and selfies are kept.</p>':''}</div>`);document.querySelectorAll('[data-setting]').forEach(input=>input.oninput=()=>{s[input.dataset.setting]=input.type==='checkbox'?input.checked:Number(input.value);audio.save()});$('#enable-audio').onclick=async()=>{const enabled=await audio.unlock();if(enabled)audio.play('button_click');if($('#enable-audio'))$('#enable-audio').textContent=enabled?'Sound is enabled':'Tap again to enable sound'};if($('#reset-game'))$('#reset-game').onclick=resetGame;document.addEventListener('bible-race-audio-state',()=>{if($('#enable-audio'))$('#enable-audio').textContent=audio.enabled?'Sound is enabled':'Enable sound on this phone'},{once:true});if($('#end-race'))$('#end-race').onclick=()=>{modal('<h2>End this race?</h2><p>The server will finalize accepted answers and save the results for everyone.</p><button id="confirm-end" class="danger wide">End race & show results</button>');$('#confirm-end').onclick=()=>{closeModal();act('end_match')}}}
 function resetGame(){modal('<h2>Reset Bible Race?</h2><p>This clears all Bible Race scores and played-question history. Accounts, selfies and Millionaire records are kept. Active races must finish first.</p><form id="reset-game-form" class="form-stack"><label>Type RESET to confirm<input name="confirm" required pattern="RESET" autocomplete="off" autocapitalize="characters"></label><button class="danger">Clear question history & scores</button></form>');$('#reset-game-form').onsubmit=e=>{e.preventDefault();run(async()=>{const result=await request('admin/reset-game',Object.fromEntries(new FormData(e.target)));closeModal();await refreshBoot();notice(result.message)})}}
 async function admin(){const data=await request('admin');nav('admin');app.innerHTML=`<section class="panel"><a class="back-link" href="#" data-go="home">Main menu</a><h1>Game accounts</h1><p class="muted">Passwords are stored as hashes. Reset an account to issue a new temporary password and recovery code.</p><div class="score-list">${data.accounts.map(a=>`<div class="score-row"><div><strong>${esc(a.name)}</strong><p>${new Date(a.created_at*1000).toLocaleDateString()}</p></div>${a.shared_key?'<span class="muted">Existing account</span>':`<button data-reset="${a.id}">Reset</button>`}</div>`).join('')}</div></section>`;document.querySelectorAll('[data-reset]').forEach(b=>b.onclick=()=>{modal('<h2>Reset this game account?</h2><p>The player will need the new password to sign in again.</p><button class="danger wide" id="confirm-reset">Reset account</button>');$('#confirm-reset').onclick=()=>run(async()=>{const result=await request('admin/reset',{id:b.dataset.reset});modal(`<h2>New account credentials</h2><p>Share these directly with the account owner.</p><p>Temporary password: <strong>${esc(result.temporary_password)}</strong></p><p>Recovery code: <strong>${esc(result.recovery_code)}</strong></p>`)})})}
 function socketHealthy(){return !!socket?.connected&&performance.now()-lastSocketOk<SOCKET_GRACE}
 function isOnline(){return navigator.onLine!==false&&performance.now()-lastOnline<ONLINE_GRACE}
 function updateConnection(){
  const online=isOnline(),banner=$('#connection');
  if(banner)banner.hidden=!state||online;
  if(state&&view==='lobby'&&$('#network-label'))$('#network-label').textContent=online?(socketHealthy()?network:'Connected · HTTP fallback'):'Reconnecting…';
  if(connectionOnline!==online){connectionOnline=online;if(view==='race'&&state?.room?.match){renderPowerControls();renderAnswers()}}
 }
 function markOnline(socketMessage=false){lastOnline=performance.now();if(socketMessage)lastSocketOk=lastOnline;updateConnection()}
 function accept(next,force=false){if(leavingRoom||!next?.room||(!state&&!force))return;if(next.room.match?.id!==state?.room.match?.id||next.room.id!==state?.room.id)lastVersion=-1;if(next.version<lastVersion&&!force)return;lastVersion=next.version;state=next;sync(next.server_time);me=me||boot?.account;const status=next.room.status;if(view==='scores'||view==='admin'){if(!force)return}if(status==='lobby'){if(view!=='lobby')lobby();else updateLobby()}else if(status==='finished'){if(view!=='results'||force)results()}else if(status==='playing'){if(view!=='race')race();else updateRace(force)}}
 function disconnect(){if(socket){socket.removeAllListeners();socket.disconnect();socket=null}lastSocketOk=-Infinity;heartbeatPending=false;lastPollStarted=-Infinity;$('#connection').hidden=true}
 function connect(){
  if(socket||!state||typeof io!=='function')return;
  const peer=io(NS(),{path:'/bible-race-socket',auth:{csrf},transports:['polling','websocket'],reconnection:true,reconnectionDelay:1000,reconnectionDelayMax:8000,timeout:7000});
  socket=peer;
  peer.on('removed',()=>{if(socket!==peer||leavingRoom)return;state=null;lastVersion=-1;disconnect();home();notice('The room creator started with ready players. You can join another room.')});
  peer.on('state',data=>{if(socket!==peer||!state||leavingRoom)return;network='Connected · Live';markOnline(true);accept(data)});
  peer.on('connect',()=>{if(socket!==peer)return;network='Connected · Live';markOnline(true);heartbeat();poll()});
  peer.on('disconnect',()=>{if(socket!==peer)return;lastSocketOk=-Infinity;heartbeatPending=false;updateConnection();poll()});
  peer.on('connect_error',()=>{if(socket!==peer)return;lastSocketOk=-Infinity;updateConnection();poll()});
 }
 const NS=()=>'/bible-race';
 function heartbeat(){
  if(!socket?.connected||heartbeatPending||document.hidden)return;
  const peer=socket,sent=performance.now();heartbeatPending=true;
  peer.timeout(4000).emit('heartbeat',(err,data)=>{
   if(socket!==peer)return;heartbeatPending=false;
   if(err||!data?.ok){lastSocketOk=-Infinity;updateConnection();poll();return}
   sync(data.server_time,sent);const ms=Math.round(performance.now()-sent);network=ms>1000?`Connection is slow · ${ms} ms`:`Connected · ${ms} ms`;markOnline(true);
  })
 }
 async function poll(){
  if(leavingRoom||document.body.classList.contains('race-startup')||!state||polling||document.hidden||navigator.onLine===false)return;
  const roomId=state.room.id;
  polling=true;lastPollStarted=performance.now();
  const controller=new AbortController(),timer=setTimeout(()=>controller.abort(),4500);
  try{
   const result=await request('state',undefined,false,controller.signal);
   if(leavingRoom||!state||state.room.id!==roomId)return;
   accept(result.state);updateConnection();if(!socket)connect();
  }catch(e){
   if(leavingRoom||state?.room.id!==roomId)return;
   if(e.status===404){state=null;lastVersion=-1;disconnect();home();notice('That waiting room has ended. You can create or join another.')}
   else updateConnection();
  }finally{clearTimeout(timer);polling=false}
 }
 function connectionWatchdog(){
  if(!state||document.hidden||document.body.classList.contains('race-startup'))return;
  updateConnection();
  // HTTP snapshots keep play alive even when the transport reconnects.
  // A slower safety poll also catches a missed WebSocket phase transition.
  const interval=socketHealthy()?4000:1000;
  if(performance.now()-lastPollStarted>=interval)poll();
 }
 async function refreshBoot(render=true){const result=await request('bootstrap');boot=result;me=result.account;state=result.state;if(render){if(state){accept(state,true);connect()}else home()}return result}
 // Bounded cache warming avoids holding dozens of decoded full-size sprites in RAM.
 async function warmAsset(url,read=r=>r.arrayBuffer(),timeout=25000){
  const controller=new AbortController(),timer=setTimeout(()=>controller.abort(),timeout);
  try{const response=await fetch(url,{cache:'force-cache',signal:controller.signal});if(!response.ok)throw Error('Asset unavailable');return await read(response)}finally{clearTimeout(timer)}
 }
 async function preloadQueue(jobs,onProgress=()=>{}){
  let cursor=0,failed=0,done=0;
  await Promise.all(Array.from({length:Math.min(4,jobs.length)},async()=>{
   while(cursor<jobs.length){const job=jobs[cursor++];try{await job.run()}catch{failed++}done++;onProgress(done,jobs.length,job.label,failed)}
  }));
  return failed;
 }
 function startupJobs(assetManifest){
  const urls=new Set([ASSETS+'ui/home_portrait.webp',ASSETS+'ui/home_screen.webp',...envs.map(e=>ASSETS+'backgrounds/'+e.file)]);
  for(const poses of Object.values(assetManifest.characters||{}))for(const pose of Object.values(poses))if(pose?.url)urls.add(pose.url);
  for(const name of ['freeze','backward','shield'])for(const kind of ['icons','cards'])urls.add(ASSETS+'powerups/'+kind+'/'+name+(kind==='icons'?'_icon':'_card')+'.webp');
  for(const name of ['Bangers-Regular.ttf','ComicNeue-Regular.ttf','ComicNeue-Bold.ttf'])urls.add('/static/bible_race/fonts/'+name);
  return [...[...urls].map(url=>({label:url.includes('/characters/')?'Preparing characters':url.includes('/backgrounds/')?'Preparing race maps':url.includes('/powerups/')?'Preparing power-ups':'Preparing game artwork',run:()=>warmAsset(url)})),...audio.preloadJobs()];
 }
 async function load(){
  const progress=$('#loading-progress'),detail=$('#loading-detail'),percent=$('#loading-percent'),enter=$('#load-enter'),retry=$('#load-retry');
  const update=(value,label)=>{progress.value=value;percent.textContent=value+'%';detail.textContent=label};
  let entered=false;
  retry.onclick=()=>location.reload();
  try{
   update(0,'Connecting to Bible Race…');
   await refreshBoot(false);
   update(8,'Preparing game resources…');
   if('serviceWorker'in navigator)navigator.serviceWorker.register('/bible-games/race/sw.js',{scope:'/bible-games/race'}).catch(()=>{});
   const reconnect=state?.room?.status==='playing';
   // A reconnect must not wait for music or a full sprite download.
   const manifestTask=warmAsset(ASSETS+'manifest.json',r=>r.json()).then(value=>{boot.assetManifest=value;return value});
   const audioTask=audio.ready.catch(()=>false);
   if(reconnect){
    await manifestTask;
    // The audio manifest normally resolves before the artwork manifest. If
    // not, allow entry immediately and retry sound on the next gesture.
    update(100,'Your race is in progress. Rejoin now.');
    enter.textContent='Rejoin Race';
    Promise.all([manifestTask,audioTask]).then(([assets])=>preloadQueue(startupJobs(assets))).catch(()=>{});
   }else{
    const [assets,audioReady]=await Promise.all([manifestTask,audioTask]);
    const jobs=startupJobs(assets);
    update(12,'Loading game artwork and audio…');
    const failed=await preloadQueue(jobs,(done,total,label)=>update(12+Math.floor(done/Math.max(1,total)*86),label+' ('+done+'/'+total+')'));
    update(100,failed||!audioReady?'Ready to play. Some assets will load when needed.':'All resources prepared. Your adventure awaits!');
    if(failed||!audioReady)retry.hidden=false;
   }
   enter.hidden=false;
   enter.onclick=event=>{
    event.stopPropagation();if(entered)return;entered=true;enter.disabled=true;
    // Select the correct music before the explicit gesture expires.
    const match=state?.room?.status==='playing'?state.room.match:null;
    if(match)audio.setMode('race',{id:match.id,startedAt:match.started_at,now});
    else audio.setMode('menu');
    document.body.classList.remove('race-startup');
    // Do not await autoplay permission, Web Audio resume or network requests.
    // The button click itself is the required Safari user activation.
    audio.unlock().then(()=>audio.play('loading_complete')).catch(()=>{});
    if(state){accept(state,true);connect();poll()}else if(invite)needsAccount(()=>join(invite));else home();
    if(app.querySelector('#race-splash'))home();
    app.focus({preventScroll:true});
   };
  }catch(error){detail.textContent=error.message||'Could not prepare Bible Race. Please retry.';retry.hidden=false}
 }
 document.addEventListener('click',e=>{const button=e.target.closest('button,a[data-go]');if(button&&!button.hasAttribute('data-answer')&&!button.hasAttribute('data-character')&&button.id!=='enable-audio')audio.play('button_click');const go=e.target.closest('[data-go]')?.dataset.go;if(go){e.preventDefault();if(go==='home')home();else if(go==='return'&&state)accept(state,true);else if(go==='rules')rules();else if(go==='settings')settings();else if(go==='login')auth();else if(go==='logout')run(async()=>{await request('logout',{});me=null;state=null;lastVersion=-1;disconnect();home()});else if(go==='create')needsAccount(create);else if(go==='join')needsAccount(()=>join());else if(go==='scores')needsAccount(()=>run(scores));else if(go==='admin')run(admin)}const action=e.target.closest('[data-action]')?.dataset.action;if(action){if(action==='leave')leaveRoom();else act(action)}});
 $('#settings-open').onclick=settings;$('#modal-close').onclick=()=>{closeModal();if(recoveryContinue){const finish=recoveryContinue;recoveryContinue=null;finish()}};
 document.addEventListener('visibilitychange',()=>{if(!document.hidden){heartbeat();poll()}});window.addEventListener('resize',()=>{layoutTrack();fitRoundCelebration()});window.addEventListener('offline',updateConnection);window.addEventListener('online',()=>{heartbeat();poll()});setInterval(updateClocks,200);setInterval(heartbeat,5000);setInterval(refreshRooms,3000);setInterval(connectionWatchdog,1000);load();
})();
