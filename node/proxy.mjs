import fs from 'node:fs';
import crypto from 'node:crypto';
import net from 'node:net';
import tls from 'node:tls';
import dns from 'node:dns/promises';
import http from 'node:http';
import https from 'node:https';
import {open,readBounded} from './client.mjs';
import {armTimeout} from './timers.mjs';
export function proxyEndpoint(value,scheme='http'){
 if(typeof value==='string')value={url:value};if(!value||typeof value!=='object')throw Error('invalid_proxy_configuration');
 let text=value.url;if(!text&&value.host&&value.port)text=(value.scheme??scheme)+'://'+value.host+':'+value.port;
 if(typeof text!=='string'||/[\r\n]/.test(text))throw Error('invalid_proxy_configuration');
 const u=new URL(text.includes('://')?text:scheme+'://'+text),protocol=u.protocol.slice(0,-1).toLowerCase();
 if(!['http','https','socks4','socks4a','socks5','socks5h'].includes(protocol)||!u.hostname||!['','/'].includes(u.pathname)||u.search||u.hash)throw Error('unsupported_proxy_scheme');
 const username=value.username??decodeURIComponent(u.username),password=value.password??decodeURIComponent(u.password);if(typeof username!=='string'||typeof password!=='string'||/[\r\n\0]/.test(username+password))throw Error('invalid_proxy_configuration');
 const host=u.hostname.toLowerCase().replace(/^\[|\]$/g,''),port=Number(u.port||(protocol==='http'?80:protocol==='https'?443:1080));if(!Number.isInteger(port)||port<1||port>65535)throw Error('invalid_proxy_configuration');
 const url=protocol+'://'+(host.includes(':')?'['+host+']':host)+':'+port,id=crypto.createHash('sha256').update(url+'\n'+username+'\n'+password).digest('hex');return {url,scheme:protocol,host,port,username,password,id};
}
export function proxySources(text){const trimmed=text.trim();if(!trimmed)return [];const rows=trimmed.startsWith('[')?JSON.parse(trimmed):trimmed.split(/\r?\n/).map(x=>x.trim()).filter(x=>x&&!x.startsWith('#'));return rows.map(v=>typeof v==='string'?{url:v,scheme:'http'}:v).filter(v=>v&&typeof v.url==='string');}
export function proxyCandidates(text,scheme='http'){let rows;try{const j=JSON.parse(text);rows=Array.isArray(j)?j:[];}catch{rows=text.split(/\r?\n/).map(x=>x.trim()).filter(x=>x&&!x.startsWith('#'));}const out=[];for(const item of rows){try{const raw=typeof item==='string'?item:(item.proxy??item.url??{host:item.host??item.ip,port:item.port,scheme:item.protocol??item.scheme??scheme,username:item.username??item.user??'',password:item.password??item.pass??''});out.push({...proxyEndpoint(typeof raw==='string'?{url:raw}:raw,scheme),...(item?.geolocation?.country?{reported_country:item.geolocation.country}:{})});}catch{}}return out;}
export class ProxyPending extends Error{constructor(){super('proxy_unavailable');this.code='PROXY_PENDING';}}
export class ProxyPool{
 constructor(config={},store){this.config=config.proxy??{};this.store=store;this.mode=this.config.mode??'off';if(!['off','prefer','required'].includes(this.mode))throw Error('invalid_proxy_mode');this.seed=config.worker_id??config.token??config.state_directory??'';this.cursor=0;this.lastRefresh=0;this.entries=[];this.reload();}
 reload(){const seed=this.store?.data.worker_identity?.worker_id??this.seed;if(seed!==this.seeded){this.seeded=seed;this.cursor=Number.parseInt(crypto.createHash('sha256').update(seed).digest('hex').slice(0,8),16);}const entries=new Map();for(const value of this.config.servers??[]){const p=proxyEndpoint(value);entries.set(p.id,p);}let cache={};if(this.config.cache_file){try{cache=JSON.parse(fs.readFileSync(this.config.cache_file,'utf8'));}catch{}}
  if(cache.schema===1)for(const value of cache.verified??[]){try{if(!value.verified_at||!value.exit_ip||!value.exit_country||this.config.required_country&&value.exit_country!==this.config.required_country)continue;const p=proxyEndpoint(value);entries.set(p.id,p);}catch{}}
  this.entries=[...entries.values()].sort((a,b)=>a.id.localeCompare(b.id));this.seedHealth=cache.health??{};
 }
 capabilities(){this.reload();return this.mode==='required'&&this.entries.length?['proxy.egress.v1']:[];}
 rotation(){
  const worker=this.store?.data.worker_identity?.worker_id??this.seed,ids=this.entries.map(p=>p.id),pool=crypto.createHash('sha256').update(JSON.stringify(ids)).digest('hex');
  const scope=crypto.createHash('sha256').update(JSON.stringify([worker,this.mode,this.config.cache_file??'',this.config.sources_file??'',this.config.required_country??''])).digest('hex'),key=crypto.createHash('sha256').update(pool+'\n'+worker).digest('hex');
  const oldKey=this.store?.data.proxy_cursor_scopes?.[scope],record=this.store?.data.proxy_cursors?.[key]??this.store?.data.proxy_cursors?.[oldKey];let start=this.cursor%Math.max(ids.length,1);
  if(record){const next=ids.indexOf(record.next_endpoint_id),last=ids.indexOf(record.last_endpoint_id);if(next>=0)start=next;else if(last>=0)start=(last+1)%ids.length;else{const successor=ids.findIndex(id=>id>record.last_endpoint_id);start=successor<0?0:successor;}}
  return {scope,key,pool,oldKey,start};
 }
 persistSelection(rotation,index){
  if(!this.store){const e=new ProxyPending();e.message='proxy_cursor_persist_failed';throw e;}
  const cursors=this.store.data.proxy_cursors,scopes=this.store.data.proxy_cursor_scopes,next={...(cursors??{})},links={...(scopes??{})};
  next[rotation.key]={schema:1,pool_id:rotation.pool,last_endpoint_id:this.entries[index].id,next_endpoint_id:this.entries[(index+1)%this.entries.length].id};links[rotation.scope]=rotation.key;
  if(rotation.oldKey&&rotation.oldKey!==rotation.key&&!Object.values(links).includes(rotation.oldKey))delete next[rotation.oldKey];
  this.store.data.proxy_cursors=next;this.store.data.proxy_cursor_scopes=links;
  try{this.store.save();}catch{if(cursors===undefined)delete this.store.data.proxy_cursors;else this.store.data.proxy_cursors=cursors;if(scopes===undefined)delete this.store.data.proxy_cursor_scopes;else this.store.data.proxy_cursor_scopes=scopes;const e=new ProxyPending();e.message='proxy_cursor_persist_failed';throw e;}
 }
 eligible(route, available) {
  const health=this.store?.data.proxy_health?.[route.id]??this.seedHealth[route.id];
  return (health?.retry_after_ms??0)<=Date.now() && (!available || available(route.id));
 }
 select(available, recovering) {
  if(this.mode==='off')return null;
  this.reload();
  const rotation=this.rotation();
  const indices=this.entries.map((_,n)=>(rotation.start+n)%this.entries.length);
  if(this.config.selection==='sticky')indices.sort((a,b)=>crypto.createHash('sha256').update(this.seeded+'\n'+this.entries[b].id).digest('hex').localeCompare(crypto.createHash('sha256').update(this.seeded+'\n'+this.entries[a].id).digest('hex')));
  let probe, selected;
  for(const index of indices) {
   const route=this.entries[index];
   if(!this.eligible(route,available))continue;
   if(recovering?.(route.id)) {
    probe??=index;
    continue;
   }
   selected=index;
   break;
  }
  const index=selected??probe;
  if(index!==undefined) {
   this.persistSelection(rotation,index);
   this.cursor=(index+1)%this.entries.length;
   return this.entries[index];
  }
  if(this.mode==='prefer')return null;
  throw new ProxyPending();
 }

 success(p){if(!p)return;this.health(p,{failures:0,retry_after_ms:0,last_ok:Date.now()});}
 failed(p){if(!p)return;const old=this.store?.data.proxy_health?.[p.id]??this.seedHealth[p.id]??{},failures=(old.failures??0)+1;this.health(p,{...old,failures,retry_after_ms:Date.now()+Math.min(300000,1000*2**Math.min(failures-1,9))});}
 health(p,h){if(this.store){this.store.data.proxy_health??={};this.store.data.proxy_health[p.id]=h;try{this.store.save();}catch{/* Health is advisory, never a failed captured result. */}}}
 async refresh({signal}={}){if(this.mode==='off'||!this.config.sources_file||Date.now()-this.lastRefresh<(this.config.sources_refresh_seconds??3600)*1000)return;this.lastRefresh=Date.now();let sources;try{sources=proxySources(fs.readFileSync(this.config.sources_file,'utf8'));}catch{return;}const candidates=new Map();for(const source of sources){try{const u=new URL(source.url);if(!['http:','https:'].includes(u.protocol)||u.username||u.password)continue;const r=await open('GET',u.href,{headers:{'User-Agent':'DistributedWorker/1'},signal,connectTimeoutMs:15000,idleTimeoutMs:30000});if(r.statusCode!==200){r.destroy();continue;}for(const p of proxyCandidates((await readBounded(r,16777216)).toString(),source.scheme??'http'))candidates.set(p.id,p);}catch{/* Discovery is advisory; credentials and addresses never enter logs. */}}
  if(this.store){this.store.data.proxy_candidates=[...candidates.values()];this.store.save();}this.reload();
 }
 environment(p){if(!p)return {};const u=new URL(p.url);if(p.username||p.password){u.username=p.username;u.password=p.password;}const url=u.href.replace(/\/$/,'');return {FLEET_TASK_PROXY_URL:url,FLEET_TASK_PROXY_REQUIRED:this.mode==='required'?'1':'0',HTTP_PROXY:url,HTTPS_PROXY:url,ALL_PROXY:url,http_proxy:url,https_proxy:url,all_proxy:url,NO_PROXY:'',no_proxy:''};}
}
function reader(socket){let buffer=Buffer.alloc(0),pending=null,error=null;const notify=()=>{if(pending){const f=pending;pending=null;f();}};const data=bytes=>{if(buffer.length+bytes.length>65536){error=Error('proxy_handshake_budget');socket.destroy(error);notify();return;}buffer=Buffer.concat([buffer,bytes]);notify();},fail=e=>{error=e??Error('proxy_closed');notify();};socket.on('data',data);socket.on('error',fail);socket.on('end',fail);return {async take(n){while(buffer.length<n){if(error)throw error;await new Promise(r=>pending=r);}const out=buffer.subarray(0,n);buffer=buffer.subarray(n);return out;},async line(){let out='';for(;;){const byte=(await this.take(1))[0];out+=String.fromCharCode(byte);if(out.endsWith('\r\n'))return out;if(out.length>16384)throw Error('proxy_invalid_response');}},detach(){socket.pause();socket.removeListener('data',data);socket.removeListener('error',fail);socket.removeListener('end',fail);if(buffer.length)socket.unshift(buffer);}};}
async function connected(socket,event){if(socket.destroyed)throw Error('proxy_closed');await new Promise((resolve,reject)=>{socket.once(event,resolve);socket.once('error',reject);});return socket;}
async function tunnel(p,target,{signal,connectTimeoutMs=15000}={}){
 let socket;const abort=()=>socket?.destroy(Error('proxy_aborted'));const stop=armTimeout(()=>socket?.destroy(Error('proxy_connect_timeout')),connectTimeoutMs);signal?.addEventListener('abort',abort,{once:true});
 try{if(signal?.aborted)throw signal.reason;socket=p.scheme==='https'?tls.connect({host:p.host,port:p.port,servername:net.isIP(p.host)?undefined:p.host,rejectUnauthorized:true}):net.connect({host:p.host,port:p.port});await connected(socket,p.scheme==='https'?'secureConnect':'connect');const r=reader(socket),port=Number(target.port||(target.protocol==='https:'?443:80)),host=target.hostname.replace(/^\[|\]$/g,'');
  if(['http','https'].includes(p.scheme)){const authority=(host.includes(':')?'['+host+']':host)+':'+port;socket.write('CONNECT '+authority+' HTTP/1.1\r\nHost: '+authority+'\r\n'+(p.username||p.password?'Proxy-Authorization: Basic '+Buffer.from(p.username+':'+p.password).toString('base64')+'\r\n':'')+'\r\n');const status=await r.line();let bytes=status.length;for(;;){const line=await r.line();bytes+=line.length;if(bytes>65536)throw Error('proxy_invalid_response');if(line==='\r\n')break;}if(!/^HTTP\/1\.[01] 2\d\d /.test(status))throw Error('proxy_connect_rejected');}
  else if(['socks5','socks5h'].includes(p.scheme)){const auth=!!(p.username||p.password);socket.write(Buffer.from(auth?[5,1,2]:[5,1,0]));const hello=await r.take(2);if(hello[0]!==5||hello[1]!== (auth?2:0))throw Error('proxy_auth_rejected');if(auth){const u=Buffer.from(p.username),pass=Buffer.from(p.password);if(u.length>255||pass.length>255)throw Error('proxy_auth_length');socket.write(Buffer.concat([Buffer.from([1,u.length]),u,Buffer.from([pass.length]),pass]));if((await r.take(2))[1]!==0)throw Error('proxy_auth_rejected');}
   let address,kind;if(p.scheme==='socks5h'&&!net.isIP(host)){address=Buffer.from(host);if(address.length>255)throw Error('proxy_host_length');address=Buffer.concat([Buffer.from([address.length]),address]);kind=3;}else{const ip=net.isIP(host)?host:(await dns.lookup(host,{family:4})).address;if(net.isIP(ip)!==4)throw Error('proxy_ipv6_not_supported');address=Buffer.from(ip.split('.').map(Number));kind=1;}const portBytes=Buffer.alloc(2);portBytes.writeUInt16BE(port);socket.write(Buffer.concat([Buffer.from([5,1,0,kind]),address,portBytes]));const reply=await r.take(4);if(reply[0]!==5||reply[1]!==0)throw Error('proxy_connect_rejected');const size=reply[3]===1?4:reply[3]===4?16:reply[3]===3?(await r.take(1))[0]:-1;if(size<0)throw Error('proxy_invalid_response');await r.take(size+2);
  }else{let ip,tail=Buffer.alloc(0);if(p.scheme==='socks4a'&&!net.isIP(host)){ip=[0,0,0,1];tail=Buffer.concat([Buffer.from(host),Buffer.from([0])]);}else{const resolved=net.isIP(host)?host:(await dns.lookup(host,{family:4})).address;if(net.isIP(resolved)!==4)throw Error('proxy_ipv6_not_supported');ip=resolved.split('.').map(Number);}const portBytes=Buffer.alloc(2);portBytes.writeUInt16BE(port);socket.write(Buffer.concat([Buffer.from([4,1]),portBytes,Buffer.from(ip),Buffer.from(p.username),Buffer.from([0]),tail]));if((await r.take(8))[1]!==90)throw Error('proxy_connect_rejected');}
  r.detach();if(target.protocol==='https:'){socket=tls.connect({socket,host,servername:net.isIP(host)?undefined:host,rejectUnauthorized:true});await connected(socket,'secureConnect');}socket.resume();return socket;
 }catch{socket?.destroy();throw new ProxyPending();}finally{stop();signal?.removeEventListener('abort',abort);}
}
export async function proxyOpen(method,url,{proxy,headers={},body,signal,connectTimeoutMs=15000,responseHeaderIdleMs=0}={}){
 if(!proxy)return open(method,url,{headers,body,signal,connectTimeoutMs,responseHeaderIdleMs});const target=new URL(url);if(target.protocol==='http:'&&['http','https'].includes(proxy.scheme)){try{const response=await open(method,proxy.url,{headers:{...headers,Host:target.host,...(proxy.username||proxy.password?{'Proxy-Authorization':'Basic '+Buffer.from(proxy.username+':'+proxy.password).toString('base64')}:{})},body,signal,connectTimeoutMs,responseHeaderIdleMs,requestOptions:{path:target.href}});if(response.statusCode===407){response.destroy();throw new ProxyPending();}return response;}catch{throw new ProxyPending();}}const agent=target.protocol==='https:'?new https.Agent({keepAlive:false,proxyEnv:{}}):new http.Agent({keepAlive:false,proxyEnv:{}});agent.createConnection=(_options,callback)=>{tunnel(proxy,target,{signal,connectTimeoutMs}).then(s=>callback(null,s),callback);};try{return await open(method,url,{headers,body,signal,connectTimeoutMs,responseHeaderIdleMs,agent});}catch{agent.destroy();throw new ProxyPending();}
}
