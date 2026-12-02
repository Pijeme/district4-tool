/** Dedicated Apps Script project, executing as the Drive folder owner. */
const MS_FOLDER = '1W7_VUDboysQKnVwvivmcinVkUuqaAPd9';
const MS_TOKEN = 'MEDIA_STUDIO_BACKUP_TOKEN';
function setupMediaStudioBackup() {
  const props = PropertiesService.getScriptProperties();
  if (!props.getProperty(MS_TOKEN)) {
    props.setProperty(MS_TOKEN, (Utilities.getUuid()+Utilities.getUuid()).replace(/-/g,''));
  }
  console.log('Backup folder: '+DriveApp.getFolderById(MS_FOLDER).getName());
  console.log(MS_TOKEN+'='+props.getProperty(MS_TOKEN));
}
function msReply(value) {
  return ContentService.createTextOutput(JSON.stringify(value)).setMimeType(ContentService.MimeType.JSON);
}
function msHash(value) {
  return Utilities.computeDigest(Utilities.DigestAlgorithm.SHA_256,value,Utilities.Charset.UTF_8)
    .map(b=>('0'+((b+256)%256).toString(16)).slice(-2)).join('');
}
function msEqual(a,b) {
  if(a.length!==b.length)return false;
  let diff=0;for(let i=0;i<a.length;i++)diff|=a.charCodeAt(i)^b.charCodeAt(i);return diff===0;
}
function doGet(){return msReply({ok:false,code:'POST_REQUIRED'});}
function doPost(event) {
  let lock;
  try {
    const raw=event && event.postData && event.postData.contents;
    if(typeof raw!=='string'||raw.length>10*1024*1024)return msReply({ok:false,code:'SIZE'});
    const data=JSON.parse(raw);
    const token=PropertiesService.getScriptProperties().getProperty(MS_TOKEN);
    if(!token||token.length<32||typeof data.token!=='string'||data.token.length>256||!msEqual(msHash(token),msHash(data.token)))return msReply({ok:false,code:'AUTH'});
    if(data.purpose!=='media_studio_backup'||typeof data.name!=='string'||!/^media-studio-\d{8}T\d{6}Z-[a-f0-9]{8}\.zip\.fernet$/.test(data.name)||typeof data.ciphertext!=='string'||!/^gAAAA[A-Za-z0-9_-]+={0,2}$/.test(data.ciphertext)||data.sha256!==msHash(data.ciphertext))return msReply({ok:false,code:'INPUT'});
    lock=LockService.getScriptLock();
    if(!lock.tryLock(20000))return msReply({ok:false,code:'BUSY'});
    const folder=DriveApp.getFolderById(MS_FOLDER);
    const existing=folder.getFilesByName(data.name);
    if(existing.hasNext()){
      const file=existing.next();
      return msReply({ok:msHash(file.getBlob().getDataAsString('UTF-8'))===data.sha256});
    }
    const file=folder.createFile(Utilities.newBlob(data.ciphertext,'application/octet-stream',data.name));
    return msReply({ok:true,id:file.getId()});
  } catch(e) {
    return msReply({ok:false,code:'FAILED'});
  } finally {if(lock)try{lock.releaseLock();}catch(e){}}
}
