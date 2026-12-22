import {put,get} from '@vercel/blob';
import crypto from 'crypto';
export const maxDuration=60;
const FILE='state-auto-cmt.json';
const ACCOUNTS={};if(process.env.ADMIN_EMAIL)ACCOUNTS[process.env.ADMIN_EMAIL.toLowerCase()]='admin';if(process.env.USER2_EMAIL)ACCOUNTS[process.env.USER2_EMAIL.toLowerCase()]='user';
const id=()=>crypto.randomUUID();
const now=()=>Date.now();
async function load(){try{const r=await get(FILE,{access:'private',useCache:false});if(!r)throw 0;return JSON.parse(await new Response(r.stream).text())}catch(e){if(!e||/not.?found|404/i.test(String(e.message||e)))return{users:{},data:{}};throw e}}
async function save(s){await put(FILE,JSON.stringify(s),{access:'private',addRandomSuffix:false,allowOverwrite:true,contentType:'application/json',cacheControlMaxAge:0})}
const hash=p=>crypto.createHash('sha256').update(p+process.env.AUTH_SECRET).digest('hex');
const sign=e=>crypto.createHmac('sha256',process.env.AUTH_SECRET).update(e).digest('hex');
function auth(req){const m=(req.headers.cookie||'').match(/session=([^;]+)/);if(!m)return null;const[e,sig]=decodeURIComponent(m[1]).split('|');return e&&ACCOUNTS[e]&&sig===sign(e)?e:null}
function streamDef(platform){return{platform,liveUrl:'',liveObjectId:'',liveTitle:'',runState:'stopped',mode:'dry_run',bankRatio:50,bank:[],bankUpdatedAt:0,pages:[],queue:[],transcripts:[],logs:[],spacingMin:45,spacingMax:90,hourlyLimit:30,lastPageIdx:-1,hostCount:0,bankCount:0,autoApprove:true,autoChunkSec:20,autoSttEngine:'phowhisper',autoCommentsPerChunk:1,commentsPerTranscript:3,lowercaseStart:true,speed:1,rules:[['chị',['cj','c']],['anh',['a']],['em',['e']],['không',['ko','k','kh']],['mình',['mk']],['được',['đc']],['với',['vs']],['luôn',['lun']]].map((r,i)=>({id:'r'+i,fromText:r[0],toText:r[1][0],toVariants:r[1],enabled:true}))}}
function parseVariants(v){const raw=Array.isArray(v)?v.flatMap(x=>String(x).split(/[,;/\n]/)):String(v||'').split(/[,;/\n]/);
 return[...new Set(raw.map(x=>x.trim()).filter(Boolean))].slice(0,10)}
function ruleVariants(r){const v=parseVariants(r?.toVariants?.length?r.toVariants:r?.toText);return v.length?v:[String(r?.toText||'')].filter(Boolean)}
function ws(s,email){s.data[email]||={};const w=s.data[email];w.fb||=streamDef('facebook');w.tiktok||=streamDef('tiktok');
 for(const st of[w.fb,w.tiktok]){const d=streamDef(st.platform);for(const k of Object.keys(d))if(st[k]===undefined)st[k]=d[k];
  for(const r of st.rules||[]){r.toVariants=ruleVariants(r);
   if(r.fromText==='không'&&r.toVariants.join('/')==='ko')r.toVariants=['ko','k','kh'];
   if(r.fromText==='chị'&&r.toVariants.join('/')==='cj')r.toVariants=['cj','c'];
   r.toText=r.toVariants[0]||''}
  st.bank=(st.bank||[]).filter(b=>b&&b.text).map(b=>({id:b.id||id(),text:String(b.text),enabled:b.enabled!==false,used:!!b.used,createdAt:b.createdAt||0,updatedAt:b.updatedAt||b.createdAt||0,usedAt:b.usedAt||0}));
  for(const pg of st.pages){pg.personaKnowledge??='low';pg.personaSpelling??='natural';pg.personaProfile??='';pg.personaNotes??='';pg.note??='';pg.sentCount??=st.queue.filter(q=>q.pageId===pg.id&&q.status==='sent').length;pg.verificationStatus??=(pg.token?'verified':'awaiting_token');pg.tokenError??=''}}return w}
function pubStream(st){return{...st,pages:st.pages.map(p=>({...p,token:undefined,tokenLast4:p.token?p.token.slice(-4):'',hasToken:!!p.token}))}}
function log(st,level,message){st.logs.unshift({id:id(),at:now(),level,message});st.logs=st.logs.slice(0,200)}
const TEEN=[[/chị/gi,['cj','c']],[/anh/gi,['a']],[/em/gi,['e']],[/không/gi,['ko','k','kh']],[/được/gi,['đc']],[/với/gi,['vs']],[/luôn/gi,['lun']],[/mình/gi,['mk']],[/bao nhiêu/gi,['bn']],[/hôm nay/gi,['hnay']]];
function normalize(t,st){let s=String(t||'').trim().replace(/\?+$/,'');
 const rules=st?.rules?.length?st.rules.filter(r=>r.enabled&&r.fromText&&ruleVariants(r).length)
  .sort((a,b)=>b.fromText.length-a.fromText.length)
  .map(r=>[new RegExp(r.fromText.replace(/[.*+?^${}()|[\]\\]/g,'\\$&'),'gi'),ruleVariants(r)]):TEEN;
 const active=rules.filter(([r])=>{r.lastIndex=0;return r.test(s)});
 const maxVars=Math.max(1,...active.map(([,v])=>v.length));
 const style=Math.floor(Math.random()*maxVars); // 1 comment = 1 kiểu teencode nhất quán, không trộn kiểu
 for(const[r,vars]of rules)s=s.replace(r,()=>vars[Math.min(style,vars.length-1)]);s=s.replace(/collagen|elastin|HA phân tử (nhỏ|lớn)/gi,'cái này');if(s&&st?.lowercaseStart!==false)s=s[0].toLowerCase()+s.slice(1);if(!s.endsWith('.'))s+='.';return s}
function hostComments(text){const t=text.toLowerCase();const out=[];
 if(/giá|ưu đãi|giảm/.test(t))out.push('cj ơi giá này còn giảm nữa k ạ','ưu đãi hnay còn bao tiền vậy cj');
 if(/khô|cấp ẩm/.test(t))out.push('da e khô bong nhẹ bôi có châm chích ko ạ','bôi mỗi lần ít thui hay nhiều mới đỡ khô ạ');
 if(/nhạy cảm|đỏ|rát/.test(t))out.push('da e hay đỏ dùng có xót ko c');
 if(/chốt|đăng kí|đăng ký/.test(t))out.push('e chốt một cái r cj kiểm tra giúp e');
 out.push('cái này dùng mấy hôm thì thấy đỡ vậy cj','e mới dùng lần đầu có khó ko cj','cj tư vấn giúp e với ạ');
 return[...new Set(out)]}
function genQueue(st,text,source){const made=[];const pages=st.pages.filter(p=>p.enabled&&(st.platform==='tiktok'||p.token));
 for(const raw of hostComments(text).slice(0,st.commentsPerTranscript||3)){const useBank=st.bank.length&&((st.bankCount+1)/(st.bankCount+st.hostCount+1))*100<=st.bankRatio;
  let txt,src;if(useBank){const avail=st.bank.filter(b=>b.enabled&&!b.used);if(avail.length){const b=avail[Math.floor(Math.random()*avail.length)];b.used=true;b.usedAt=now();b.updatedAt=now();st.bankUpdatedAt=now();txt=normalize(b.text,st);src='bank';st.bankCount++} }
  if(!txt){txt=normalize(raw,st);src='host';st.hostCount++}
  st.lastPageIdx=pages.length?(st.lastPageIdx+1)%pages.length:-1;const page=pages[st.lastPageIdx];
  const gap=st.spacingMin+Math.floor(Math.random()*(st.spacingMax-st.spacingMin+1));
  const item={id:id(),text:txt,source:src,pageId:page?.id||null,pageName:page?.name||'',status:'pending',createdAt:now(),scheduledAt:now()+gap*1000,gapSec:gap,transcript:text,externalId:'',error:''};
  st.queue.push(item);made.push(item)}
 log(st,'ok',`Transcript (${source}) → ${made.length} comment: `+made.map(m=>m.text).join(' '));return made}
async function dispatch(st,item){if(item.status!=='pending')return{duplicate:true};
 const sentHour=st.queue.filter(q=>q.status==='sent'&&q.sentAt>now()-3600e3).length;
 if(sentHour>=st.hourlyLimit){item.error='Đạt giới hạn/giờ';return{postponed:true}}
 item.status='dispatching';
 try{
  if(st.mode==='eaa_live'&&st.platform==='facebook'){const page=st.pages.find(p=>p.id===item.pageId);if(!page?.token)throw Error('Chưa có Page/token');
   const r=await fetch(`https://graph.facebook.com/v21.0/${st.liveObjectId}/comments`,{method:'POST',headers:{'Content-Type':'application/x-www-form-urlencoded'},body:new URLSearchParams({message:item.text,access_token:page.token})});
   const j=await r.json();if(!r.ok||j.error)throw Error(j.error?.message||'Graph API lỗi');item.externalId=j.id||''}
  else if(st.mode==='eaa_live'&&st.platform==='tiktok'){throw Error('TikTok gửi thật qua worker trình duyệt, web giữ hàng đợi chờ worker')}
  item.status='sent';item.sentAt=now();const pg2=st.pages.find(p=>p.id===item.pageId);if(pg2){pg2.sentCount=(pg2.sentCount||0)+1;pg2.lastUsedAt=now()}log(st,'ok',`${st.mode==='eaa_live'?'THẬT':'DRY-RUN'} · ${item.pageName||st.platform}: “${item.text}” ${item.externalId?'· '+item.externalId:''}`);return{ok:true}}
 catch(e){item.status='pending';item.error=String(e.message||e);log(st,'error','Gửi lỗi: '+item.error);return{error:item.error}}}
export default async function handler(req,res){
 const send=(code,obj,headers={})=>{res.writeHead(code,{'Content-Type':'application/json',...headers});res.end(JSON.stringify(obj))};
 try{const s=await load();s.users||={};s.data||={};
  if(req.method==='GET'){const email=auth(req);if(!email)return send(200,{authed:false});
   const w=ws(s,email);return send(200,{authed:true,email,role:ACCOUNTS[email],fb:pubStream(w.fb),tiktok:pubStream(w.tiktok)})}
  let body='';for await(const c of req)body+=c;const b=body?JSON.parse(body):{};
  if(b.action==='login'){const email=String(b.email||'').toLowerCase().trim();if(!ACCOUNTS[email])return send(403,{error:'Email chưa được cấp tài khoản'});
   if(!s.users[email]?.hash){if(!b.password||b.password.length<6)return send(400,{error:'Lần đầu: tự đặt mật khẩu từ 6 ký tự'});
    s.users[email]={hash:hash(b.password),createdAt:now()};ws(s,email);await save(s)}
   else if(s.users[email].hash!==hash(b.password||''))return send(403,{error:'Sai mật khẩu'});
   return send(200,{ok:true,email},{'Set-Cookie':`session=${encodeURIComponent(email+'|'+sign(email))}; Path=/; HttpOnly; Secure; SameSite=Lax; Max-Age=2592000`})}
  if(b.action==='workerTranscript'){if(!process.env.WORKER_KEY||b.key!==process.env.WORKER_KEY)return send(403,{error:'worker key sai'});
   const email=String(b.email||'').toLowerCase();if(!ACCOUNTS[email])return send(403,{error:'email sai'});const st=ws(s,email)[b.stream==='tiktok'?'tiktok':'fb'];
   st.transcripts.unshift({id:id(),text:b.text,at:now(),source:'auto-stt'});const made=genQueue(st,b.text,'auto-stt');
   let dispatched=[];if(st.runState==='running')for(const it of made)if(it.scheduledAt<=now())dispatched.push(await dispatch(st,it));
   await save(s);return send(200,{ok:true,made:made.map(m=>m.text),dispatched})}
  const email=auth(req);if(!email)return send(401,{error:'Chưa đăng nhập'});const w=ws(s,email);const st=w[b.stream==='tiktok'?'tiktok':'fb'];
  if(b.action==='logout')return send(200,{ok:true},{'Set-Cookie':'session=; Path=/; HttpOnly; Secure; Max-Age=0'});
  if(b.action==='saveSession'){st.liveUrl=b.liveUrl||'';st.liveTitle=b.liveTitle||'';st.liveObjectId=b.liveObjectId||((b.liveUrl||'').match(/videos\/(\d+)/)||[])[1]||'';log(st,'info','Lưu phiên live '+st.liveUrl)}
  else if(b.action==='saveSettings'||b.action==='saveBankSettings'){let added=0;
   if(b.action==='saveBankSettings'){const lines=String(b.text||'').split('\n').map(x=>x.trim()).filter(Boolean);
    for(const t of lines)if(!st.bank.some(x=>x.text===t)){st.bank.push({id:id(),text:t,enabled:true,used:false,createdAt:now(),updatedAt:now(),usedAt:0});added++}}
   st.bankRatio=Math.max(0,Math.min(100,b.bankRatio===undefined?st.bankRatio:+b.bankRatio||0));st.spacingMin=+b.spacingMin||st.spacingMin||45;st.spacingMax=+b.spacingMax||st.spacingMax||90;st.hourlyLimit=+b.hourlyLimit||st.hourlyLimit||30;if(b.mode)st.mode=b.mode==='eaa_live'?'eaa_live':'dry_run';
   st.bankUpdatedAt=now();log(st,'ok',`Lưu kho cố định: +${added} câu mới, tổng ${st.bank.length} câu, tỉ lệ kho ${st.bankRatio}%`)}
  else if(b.action==='addPage'){const page={id:id(),name:b.name||'',url:b.url||'',graphId:b.graphId||'',token:b.token||'',enabled:true,persona:b.persona||'',personaKnowledge:b.personaKnowledge||'low',personaSpelling:b.personaSpelling||'natural',personaProfile:b.personaProfile||'',personaNotes:b.personaNotes||'',note:b.note||'',sentCount:0,verificationStatus:b.token?'verified':'awaiting_token',tokenError:''};
   if(st.platform==='facebook'&&page.token){const r=await fetch('https://graph.facebook.com/v21.0/me?fields=id,name&access_token='+encodeURIComponent(page.token));const j=await r.json();
    if(!r.ok||j.error)return send(400,{error:'Token không đạt: '+(j.error?.message||r.status)});page.graphId=j.id;page.name=j.name;page.verifiedAt=now()}
   st.pages.push(page);log(st,'ok','Thêm '+(st.platform==='facebook'?'Page ':'tài khoản ')+page.name)}
  else if(b.action==='togglePage'){const p=st.pages.find(x=>x.id===b.id);if(p)p.enabled=!p.enabled}
  else if(b.action==='deletePage'){st.pages=st.pages.filter(x=>x.id!==b.id)}
  else if(b.action==='saveBank'){const lines=String(b.text||'').split('\n').map(x=>x.trim()).filter(Boolean);let added=0;
   for(const t of lines)if(!st.bank.some(x=>x.text===t)){st.bank.push({id:id(),text:t,enabled:true,used:false,createdAt:now(),updatedAt:now(),usedAt:0});added++}
   st.bankUpdatedAt=now();log(st,'ok',`Lưu kho cố định: +${added} câu mới, tổng ${st.bank.length} câu`)}
  else if(b.action==='resetBank'){st.bank.forEach(x=>{x.used=false;x.usedAt=0;x.updatedAt=now()});st.bankUpdatedAt=now();log(st,'info','Reset trạng thái đã dùng của kho cố định')}
  else if(b.action==='addTranscript'){st.transcripts.unshift({id:id(),text:b.text,at:now(),source:'paste'});genQueue(st,b.text,'paste')}
  else if(b.action==='setRun'){st.runState=b.state;log(st,'warn','Trạng thái chạy: '+b.state);
   if(b.state==='running'){for(const it of st.queue.filter(q=>q.status==='pending'&&q.scheduledAt<=now()))await dispatch(st,it)}}
  else if(b.action==='dispatchDue'){for(const it of st.queue.filter(q=>q.status==='pending'&&q.scheduledAt<=now()))await dispatch(st,it)}
  else if(b.action==='dispatchOne'){const it=st.queue.find(q=>q.id===b.id);if(it)await dispatch(st,it)}
  else if(b.action==='deleteQueue'){st.queue=st.queue.filter(q=>q.id!==b.id)}
  else if(b.action==='clearDone'){st.queue=st.queue.filter(q=>q.status==='pending')}
  else if(b.action==='updatePage'){const p=st.pages.find(x=>x.id===b.id);if(p)Object.assign(p,{name:b.name??p.name,url:b.url??p.url,note:b.note??p.note,personaKnowledge:b.personaKnowledge??p.personaKnowledge,personaSpelling:b.personaSpelling??p.personaSpelling,personaProfile:b.personaProfile??p.personaProfile,personaNotes:b.personaNotes??p.personaNotes,enabled:b.enabled??p.enabled})}
  else if(b.action==='verifyPage'){const p=st.pages.find(x=>x.id===b.id);if(!p?.token)return send(400,{error:'Page chưa có token'});
   const r=await fetch('https://graph.facebook.com/v21.0/me?fields=id,name&access_token='+encodeURIComponent(p.token));const j=await r.json();
   if(!r.ok||j.error){p.verificationStatus='token_invalid';p.tokenError=j.error?.message||'Token lỗi';log(st,'error','Token '+p.name+' lỗi: '+p.tokenError)}
   else{p.verificationStatus='verified';p.tokenError='';p.graphId=j.id;p.verifiedAt=now();log(st,'ok','Token '+p.name+' kiểm tra đạt (Graph ID '+j.id+')')}}
  else if(b.action==='removeToken'){const p=st.pages.find(x=>x.id===b.id);if(p){p.token='';p.verificationStatus='awaiting_token'}}
  else if(b.action==='saveAutoSettings'){st.autoChunkSec=Math.max(15,Math.min(30,+b.autoChunkSec||20));st.autoSttEngine=b.autoSttEngine==='faster-whisper'?'faster-whisper':'phowhisper';st.autoCommentsPerChunk=Math.max(1,+b.autoCommentsPerChunk||1);st.commentsPerTranscript=Math.max(1,+b.commentsPerTranscript||3);st.lowercaseStart=!!b.lowercaseStart;st.speed=+b.speed||1;st.autoApprove=b.autoApprove!==false;log(st,'info','Lưu cấu hình tự động hoá worker')}
  else if(b.action==='saveRule'){const fromText=String(b.fromText||'').trim(),toVariants=parseVariants(b.toVariants?.length?b.toVariants:b.toText);
   if(!fromText||!toVariants.length)return send(400,{error:'Nhập đủ Từ gốc và ít nhất 1 cách viết thay (nhiều cách ngăn bằng dấu /).'});
   if(b.id){const r=st.rules.find(x=>x.id===b.id);if(r)Object.assign(r,{fromText,toText:toVariants[0],toVariants,enabled:b.enabled!==false})}
   else st.rules.push({id:id(),fromText,toText:toVariants[0],toVariants,enabled:true})}
  else if(b.action==='deleteRule'){st.rules=st.rules.filter(x=>x.id!==b.id)}
  else if(b.action==='previewNormalize'){return send(200,{ok:true,text:normalize(b.text,st)})}
  else if(b.action==='updateBank'){const x=st.bank.find(y=>y.id===b.id);if(x){if(b.text!==undefined)x.text=b.text;if(b.enabled!==undefined)x.enabled=b.enabled;if(b.used!==undefined){x.used=b.used;x.usedAt=b.used?now():0}x.updatedAt=now();st.bankUpdatedAt=now()}}
  else if(b.action==='deleteBank'){st.bank=st.bank.filter(x=>x.id!==b.id);st.bankUpdatedAt=now()}
  else if(b.action==='updateQueue'){const q=st.queue.find(x=>x.id===b.id);if(q&&q.status==='pending')q.text=normalize(b.text,st)}
  else if(b.action==='clearLogs'){st.logs=[]}
  else return send(400,{error:'action lạ'});
  await save(s);return send(200,{ok:true,fb:pubStream(w.fb),tiktok:pubStream(w.tiktok)})}
 catch(e){return send(500,{error:String(e.message||e)})}}
