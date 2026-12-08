import test from 'node:test';import assert from 'node:assert/strict';import fs from 'node:fs';import os from 'node:os';import path from 'node:path';import crypto from 'node:crypto';import {fixture} from './fixture.mjs';import {Store} from '../node/store.mjs';import {Client} from '../node/client.mjs';import {Commands,inspectExecutable} from '../node/command.mjs';import {Worker} from '../node/worker.mjs';
const executable=process.execPath,sha256=crypto.createHash('sha256').update(fs.readFileSync(executable)).digest('hex');
const job=()=>({id:'command-job',attempt_id:'command-attempt',fencing_token:1,operation:'command.run',input:{program:'fixture-v1',payload:{bytes:400013}},lease_until:new Date(Date.now()+60000).toISOString()});
const source=`let input='';process.stdin.on('data',x=>input+=x);process.stdin.on('end',async()=>{const p=JSON.parse(input);if(p.inspect){process.stdout.write(JSON.stringify({input:p,env:process.env,args:process.argv.slice(1)}));return;}if(p.wait){process.stdout.write(Buffer.alloc(4097,0xab));setInterval(()=>{},1000);return;}for(let n=0;n<(p.bytes??0);n+=137){if(!process.stdout.write(Buffer.alloc(Math.min(137,p.bytes-n),0xa3)))await new Promise(r=>process.stdout.once('drain',r));}process.stderr.write('x'.repeat(p.stderr??31));process.exitCode=p.exit??0;});`;
function setup(f,dir,overrides={}){const config={gateway:f.url,worker_id:'w',token:'PRIVATE-WORKER-TOKEN',state_directory:path.join(dir,'state'),chunk_bytes:1024,commands:{'fixture-v1':{executable,argv:['-e',source],sha256,capability:'program.fixture.v1',replay:'safe',stderr_bytes:8,...overrides}}};const store=new Store(config.state_directory),client=new Client(config);return {config,store,client,commands:new Commands(config,client,store)};}
async function temp(run){const f=await fixture(),dir=fs.mkdtempSync(path.join(os.tmpdir(),'fleet-command-'));try{await run(f,dir);}finally{await f.close();fs.rmSync(dir,{recursive:true,force:true});}}
test('configured hash-verified capability only; missing program and changed binary never advertise',async()=>temp(async(f,dir)=>{const v=setup(f,dir);assert.deepEqual(v.commands.capabilities(),['command.run.v1','program.fixture.v1']);const bad=setup(f,dir,{sha256:'0'.repeat(64)});assert.deepEqual(bad.commands.capabilities(),[]);const absent=new Commands({...v.config,commands:{}},v.client,v.store);assert.deepEqual(absent.capabilities(),[]);await assert.rejects(absent.execute(job()),/invalid_command_configuration/);}));
test('fragmented binary stdout is streamed exactly; no stderr in artifact; durable result reused',async()=>temp(async(f,dir)=>{const v=setup(f,dir),j=job(),r=await v.commands.execute(j);assert.equal(r.exit_code,0);assert.equal(r.artifact.length,j.input.payload.bytes);assert.equal(r.artifact.sha256,crypto.createHash('sha256').update(Buffer.alloc(j.input.payload.bytes,0xa3)).digest('hex'));assert.equal(r.stderr.bytes,31);assert.equal(r.stderr.retained_bytes,8);assert.equal(Buffer.from(r.stderr.tail_base64,'base64').toString(),'xxxxxxxx');assert.equal(r.stderr.truncated,true);assert.equal(f.uploads.size,1);assert.deepEqual(await new Commands(v.config,v.client,new Store(v.store.directory)).execute(j),r);assert.equal(f.uploads.size,1);}));
test('only payload reaches stdin, fixed argv only, parent secrets/config are absent from child env',async()=>temp(async(f,dir)=>{const secret=process.env.FLEET_PRIVATE_TEST;process.env.FLEET_PRIVATE_TEST='DO-NOT-INHERIT';try{const v=setup(f,dir),j=job();j.input.payload={inspect:true};const r=await v.commands.execute(j),u=f.uploads.get(r.artifact.artifact_id),out=JSON.parse(Buffer.concat(u.parts).toString());assert.deepEqual(out.input,j.input.payload);assert.equal(out.env.FLEET_PRIVATE_TEST,undefined);assert.equal(out.env.WORKER_TOKEN,undefined);assert.ok(!JSON.stringify(out).includes(v.config.token));assert.ok(!JSON.stringify(out).includes('state_directory'));assert.equal(out.args.length,0);}finally{if(secret===undefined)delete process.env.FLEET_PRIVATE_TEST;else process.env.FLEET_PRIVATE_TEST=secret;}}));
test('task path/argv injection and unenforceable native network policy are rejected before launch',async()=>temp(async(f,dir)=>{const v=setup(f,dir);for(const input of [{program:'fixture-v1',payload:{},argv:['evil']},{program:'fixture-v1',payload:{},executable:'/any/path'}])await assert.rejects(v.commands.execute({...job(),input}),/invalid_command_input/);await assert.rejects(v.commands.execute({...job(),network:{origins:['https://example.invalid']}}),/network_policy_not_enforceable/);assert.equal(f.uploads.size,0);}));
test('nonzero exit produces failed completion retaining streamed stdout artifact and bounded stderr',async()=>temp(async(f,dir)=>{const v=setup(f,dir),j=job();j.input.payload={bytes:257,exit:7,stderr:10000};const worker=new Worker(v.config,{store:v.store,client:v.client});const completion=await worker.execute(j);assert.equal(completion.status,'failed');assert.equal(completion.result.exit_code,7);assert.equal(completion.result.artifact.length,257);assert.equal(completion.result.stderr.retained_bytes,8);assert.deepEqual(completion.artifact_ids,[completion.result.artifact.artifact_id]);assert.equal(v.store.data.outbox[j.attempt_id].body.status,'failed');}));
test('cancellation kills active child and preserves acknowledged binary stdout as candidate evidence',async()=>temp(async(f,dir)=>{const v=setup(f,dir),j=job(),controller=new AbortController();j.input.payload={wait:true};const running=v.commands.execute(j,{signal:controller.signal,progress:()=>controller.abort(Error('cancelled'))});await assert.rejects(running,error=>{assert.equal(error.responseResult.exit_code,null);assert.equal(error.responseResult.error_code,'cancelled');assert.ok(error.artifact);assert.equal(error.artifact.length,4097);return true;});assert.ok(v.store.data.command_runs[j.attempt_id].result);}));
test('never replay interrupted execution is uncertain; safe replay starts retained new upload generation',async()=>temp(async(f,dir)=>{const v=setup(f,dir,{replay:'never'}),j=job();const r=await v.commands.execute(j),state=v.store.data.command_runs[j.attempt_id];delete state.result;delete state.stdout_complete;delete state.exit_recorded;state.phase='started';v.store.save();await assert.rejects(v.commands.execute(j),/command_outcome_uncertain/);v.config.commands['fixture-v1'].replay='safe';const r2=await v.commands.execute(j);assert.notEqual(r2.artifact.artifact_id,r.artifact.artifact_id);assert.equal(f.uploads.size,2);assert.equal(r2.artifact.sha256,r.artifact.sha256);}));
test('lost chunk and finish ACK replay same bytes without reexecuting program',async()=>temp(async(f,dir)=>{const v=setup(f,dir),j=job();f.fault.dropChunkOnce=true;f.fault.dropFinishOnce=true;const r=await v.commands.execute(j);assert.equal(r.artifact.length,j.input.payload.bytes);assert.equal(f.uploads.size,1);assert.equal(v.store.data.command_runs[j.attempt_id].generation,0);}));
test('durable stdout+exit metadata recover seal after restart without respawning',async()=>temp(async(f,dir)=>{const v=setup(f,dir),j=job(),r=await v.commands.execute(j),state=v.store.data.command_runs[j.attempt_id];delete state.result;state.phase='started';v.store.save();const recovered=await new Commands(v.config,v.client,new Store(v.store.directory)).execute(j);assert.deepEqual(recovered,r);assert.equal(f.uploads.size,1);}));
test('matching completion ACK alone cleans command state; changed pending input cannot overwrite evidence',async()=>temp(async(f,dir)=>{const v=setup(f,dir),j=job(),r=await v.commands.execute(j);await assert.rejects(v.commands.execute({...j,input:{program:'fixture-v1',payload:{bytes:2}}}),/pending_input_changed/);v.store.putCompletion(j,{...v.client.identity(j),status:'succeeded',result:r});assert.throws(()=>v.store.acknowledge(j.attempt_id,{job_id:j.id,attempt_id:'different',committed:true}),/ack_mismatch/);assert.ok(v.store.data.command_runs[j.attempt_id]);v.store.acknowledge(j.attempt_id,{job_id:j.id,attempt_id:j.attempt_id,committed:true});assert.equal(v.store.data.command_runs[j.attempt_id],undefined);}));

test('claim profile advertises configured version only while executable is actually usable',async()=>temp(async(f,dir)=>{const v=setup(f,dir),worker=new Worker(v.config,{store:v.store,client:v.client});await worker.tick();assert.ok(f.profileHeaders[0].profile.capabilities.includes('command.run.v1'));assert.ok(f.profileHeaders[0].profile.capabilities.includes('program.fixture.v1'));v.config.commands['fixture-v1'].sha256='0'.repeat(64);await worker.tick();assert.ok(!f.profileHeaders.at(-1).profile.capabilities.includes('command.run.v1'));assert.ok(f.profileHeaders.at(-1).profile.capabilities.includes('sha256'));const restricted=new Commands({...v.config,network:{origins:[]}},v.client,v.store);assert.deepEqual(restricted.capabilities(),[]);}));
test('live lease loss kills native execution and preserves captured stdout in failed completion',async()=>{let progressSeen=false;const f=await fixture({routes:async(req,res,p)=>{if(p!=='/v1/jobs/command-job/heartbeat')return false;let raw='';for await(const part of req)raw+=part;const body=JSON.parse(raw);progressSeen=body.progress?.phase==='command_stdout';res.writeHead(progressSeen?409:200,{'Content-Type':'application/json'});res.end(JSON.stringify(progressSeen?{error:'lease_lost'}:{lease_until:new Date(Date.now()+5000).toISOString()}));return true;}}),dir=fs.mkdtempSync(path.join(os.tmpdir(),'fleet-command-lease-'));try{const v=setup(f,dir),j=job();j.input.payload={wait:true};v.config.heartbeat_ms=10;const worker=new Worker(v.config,{store:v.store,client:v.client}),completion=await worker.execute(j);assert.equal(progressSeen,true);assert.equal(completion.status,'failed');assert.equal(completion.error.code,'lease_lost');assert.equal(completion.result.artifact.length,4097);assert.equal(completion.result.exit_code,null);}finally{await f.close();fs.rmSync(dir,{recursive:true,force:true});}});
test('explicit fixed dependency environment is supplied without inheriting parent variables',async()=>temp(async(f,dir)=>{const v=setup(f,dir,{env:{PATH:'/operator/dependencies',APPLICATION_MODE:'fixed'}}),j=job();j.input.payload={inspect:true};const result=await v.commands.execute(j),out=JSON.parse(Buffer.concat(f.uploads.get(result.artifact.artifact_id).parts).toString());assert.equal(out.env.PATH,'/operator/dependencies');assert.equal(out.env.APPLICATION_MODE,'fixed');assert.equal(out.env.HOME,undefined);}));

test('idle admission reuses exact fd/stat cache and each new spawn verifies executable again',async()=>temp(async(f,dir)=>{const v=setup(f,dir);let reads=0;const commands=new Commands(v.config,v.client,v.store,{inspect:file=>{reads++;return inspectExecutable(file);}});assert.ok(commands.capabilities().length);assert.ok(commands.capabilities().length);assert.equal(reads,1);await commands.execute(job());assert.equal(reads,2);commands.capabilities();assert.equal(reads,2);const record=commands.verified.values().next().value;record.fingerprint='invalidated-stat-fingerprint';assert.ok(commands.capabilities().length);assert.equal(reads,3);assert.ok(commands.capabilities().length);assert.equal(reads,3);}));
test('large native stdout stays streamed in bounded chunks with no local binary payload file',async()=>temp(async(f,dir)=>{const v=setup(f,dir),j=job();v.config.chunk_bytes=65536;j.input.payload={bytes:32*1024*1024+13,stderr:0};const r=await new Commands(v.config,v.client,v.store).execute(j),digest=crypto.createHash('sha256');for(let n=0;n<j.input.payload.bytes;n+=65536)digest.update(Buffer.alloc(Math.min(65536,j.input.payload.bytes-n),0xa3));assert.equal(r.artifact.sha256,digest.digest('hex'));assert.equal(r.artifact.length,j.input.payload.bytes);const u=f.uploads.get(r.artifact.artifact_id);assert.ok([...u.segments.values()].every(segment=>segment.length<=65536));assert.ok(fs.readdirSync(v.store.directory).every(name=>name==='state.json'));assert.ok(fs.statSync(v.store.path).size<16384);}));

test('durable failed result with zero process exit never becomes a successful recovery',async()=>temp(async(f,dir)=>{const v=setup(f,dir),j=job(),r=await v.commands.execute(j);const state=v.store.data.command_runs[j.attempt_id];state.result.error_code='command_stdin_failed';v.store.save();await assert.rejects(new Commands(v.config,v.client,new Store(v.store.directory)).execute(j),error=>{assert.equal(error.message,'command_stdin_failed');assert.equal(error.artifact.artifact_id,r.artifact.artifact_id);return true;});assert.equal(f.uploads.size,1);}));
test('required native proxy env is explicit, safe configured transport-exit rotates and keeps all artifact generations',async()=>temp(async(f,dir)=>{const v=setup(f,dir,{proxy_env:true,proxy_failure_exit_codes:[75]});v.config.proxy={mode:'required',servers:[{url:'http://127.0.0.1:101',username:'private-user',password:'private-password'},{url:'http://127.0.0.1:102'}]};const code=`let s='';process.stdin.on('data',x=>s+=x);process.stdin.on('end',()=>{const u=process.env.FLEET_TASK_PROXY_URL;process.stdout.write(JSON.stringify({proxy:u,required:process.env.FLEET_TASK_PROXY_REQUIRED,bypass:process.env.NO_PROXY}));if(u.includes(':101')){process.stderr.write(u);process.exitCode=75;}});`;v.config.commands['fixture-v1'].argv=['-e',code];v.config.commands['fixture-v1'].stderr_bytes=1000;const commands=new Commands(v.config,v.client,v.store);commands.proxyPool.cursor=commands.proxyPool.entries.findIndex(p=>p.port===101);const j=job(),r=await commands.execute(j);assert.equal(r.exit_code,0);const out=JSON.parse(Buffer.concat(f.uploads.get(r.artifact.artifact_id).parts));assert.equal(out.required,'1');assert.equal(out.bypass,'');assert.ok(out.proxy.endsWith(':102'));assert.equal(f.uploads.size,2);assert.equal(Object.keys(v.store.data.job_artifacts[j.id]).length,2);const saved=JSON.stringify(v.store.data.command_runs);assert.ok(!saved.includes('private-password'));}));
test('required native opt-in and never transport result cannot silently bypass proxy or reexecute',async()=>temp(async(f,dir)=>{const v=setup(f,dir,{replay:'never',proxy_env:true,proxy_failure_exit_codes:[75]});v.config.proxy={mode:'required',servers:[{url:'http://127.0.0.1:101'}]};v.config.commands['fixture-v1'].argv=['-e',"process.stdout.write('partial');process.exitCode=75"];const commands=new Commands(v.config,v.client,v.store);await assert.rejects(commands.execute(job()),e=>e.responseResult.exit_code===75);await assert.rejects(commands.execute(job()),e=>e.responseResult.exit_code===75);assert.equal(f.uploads.size,1);v.config.commands['fixture-v1'].proxy_env=false;assert.deepEqual(new Commands(v.config,v.client,v.store).capabilities(),[]);}));
test('cancellation ends a transport-retry wait and kills native child rather than retry forever',async()=>temp(async(f,dir)=>{const v=setup(f,dir),j=job(),controller=new AbortController(),request=v.client.request.bind(v.client);j.input.payload={wait:true};let attempts=0;v.client.request=async(method,route,options)=>{if(method==='PUT'){attempts++;controller.abort(Error('cancelled'));const e=Error('interrupted');e.code='ECONNRESET';throw e;}return request(method,route,options);};await assert.rejects(v.commands.execute(j,{signal:controller.signal}),/interrupted/);assert.equal(attempts,1);assert.equal(v.store.data.command_runs[j.attempt_id].exit_recorded,true);}));

test('negotiated small stdout seals once and a lost receipt reuses its key',async()=>temp(async(f,dir)=>{
 const v=setup(f,dir),j=job();j.sealed_artifact_put=true;j.input.payload={bytes:127};f.fault.dropFinishOnce=true;
 const result=await v.commands.execute(j);
 assert.equal(f.uploads.size,1);assert.equal(result.artifact.sha256,crypto.createHash('sha256').update(Buffer.alloc(127,0xa3)).digest('hex'));
 assert.equal(f.uploads.get(result.artifact.artifact_id).segments,undefined);
}));

test('deferred command returns transport evidence once and preserves outputs across restart',async()=>temp(async(f,dir)=>{
 const {CommandRoutes}=await import('../node/command-routes.mjs');
 for (const sealed of [true,false]) {
  for (const [exit,bytes] of [[75,0],[0,0],[75,31],[1,0],[0,31]]) {
   const v=setup(f,fs.mkdtempSync(path.join(dir,'case-')),{proxy_env:true,proxy_failure_exit_codes:[75]});
   v.config.proxy={mode:'required',servers:['http://127.0.0.1:1080']};
   v.config.commandRoutes=new CommandRoutes({data:{},save(){}});
   const j=job();j.id=crypto.randomUUID();j.attempt_id=crypto.randomUUID();j.sealed_artifact_put=sealed;j.input.payload={exit,bytes};
   const previous=f.uploads.size;
   const receipt=await new Worker(v.config,{store:v.store,client:v.client}).execute(j);
   assert.equal(receipt.status,exit?'failed':'succeeded');
   assert.equal(receipt.result.exit_code,exit);
   assert.equal(receipt.result.stderr.retained_bytes,8);
   assert.equal(f.uploads.size-previous,Number(exit!==75||bytes!==0));
   if(exit===75 && bytes===0){
    assert.deepEqual(receipt.artifact_ids,[]);
    assert.equal(receipt.error.code,'command_proxy_transport');
    const restarted=new Commands(v.config,v.client,new Store(v.store.directory));
    await assert.rejects(restarted.execute(j),/command_proxy_transport/);
    assert.equal(f.uploads.size,previous);
    assert.equal(v.store.data.command_runs[j.attempt_id].generation,0);
    assert.deepEqual(restarted.capabilities(),[]);
   } else assert.equal(receipt.result.artifact.length,bytes);
  }
 }
}));

test('concurrent slots advertise guarded work only with a permit and a usable route',async()=>temp(async(f,dir)=>{
 const {CommandRoutes}=await import('../node/command-routes.mjs');
 const routes=new CommandRoutes({data:{},save(){}});
 const makeSlot=()=>{
  const v=setup(f,fs.mkdtempSync(path.join(dir,'slot-')),{proxy_env:true,proxy_failure_exit_codes:[75]});
  v.config.commandRoutes=routes;
  v.config.proxy={mode:'required',servers:['http://127.0.0.1:1080']};
  return new Worker(v.config,{store:v.store,client:v.client});
 };
 const first=makeSlot(),second=makeSlot();
 let notify,release;
 const sent=new Promise(r=>notify=r),hold=new Promise(r=>release=r);
 const caps=[];
 for(const worker of [first,second]){
  const request=worker.client.request.bind(worker.client);
  worker.client.request=async(method,url,options)=>{
   if(url==='/v1/jobs/claim'){
    caps.push(options.json.capabilities);
    if(worker===first){notify();await hold;throw Error('interrupted claim');}
    return null;
   }
   return request(method,url,options);
  };
 }
 const interrupted=assert.rejects(first.tick(),/interrupted claim/);
 try {await sent;await second.tick();}finally{release();await interrupted;}
 await second.tick();
 const route=second.commands.proxyPool.entries[0];
 second.store.data.proxy_health={[route.id]:{retry_after_ms:Date.now()+60000}};
 await second.tick();
 assert.deepEqual(caps.map(c=>c.includes('program.fixture.v1')),[true,false,true,false]);
 assert.ok(caps.every(c=>c.includes('sha256')));
 assert.equal(routes.claims.size,0);
}));
