import test from 'node:test';
import assert from 'node:assert/strict';
import {transition,validatePolicy,MemoryStorage,RateLimiter,DurableObjectStorage,RateLimitObject,rateLimitHeaders,tooManyRequests} from '../dist/index.js';
const P=(algorithm,limit=5,windowMs=1000)=>({algorithm,limit,windowMs});
const algorithms=['fixed-window','sliding-window','token-bucket'];
for(const algorithm of algorithms){
  const policy=P(algorithm);
  test(algorithm+' initial quota',()=>{const x=transition(undefined,policy,1,0);assert.equal(x.decision.allowed,true);assert.equal(x.decision.remaining,4)});
  test(algorithm+' exact exhaustion',()=>{const x=transition(undefined,policy,5,0);assert.equal(x.decision.remaining,0);assert.equal(x.decision.allowed,true)});
  test(algorithm+' denied cost does not debit',()=>{let x=transition(undefined,policy,4,0);x=transition(x.state,policy,2,0);assert.equal(x.decision.allowed,false);assert.equal(x.decision.remaining,1);assert.equal(transition(x.state,policy,1,0).decision.allowed,true)});
  test(algorithm+' complete recovery',()=>{const x=transition(undefined,policy,5,0);assert.equal(transition(x.state,policy,5,1000).decision.allowed,true)});
  test(algorithm+' no clock rollback refill',()=>{const x=transition(undefined,policy,5,900);const y=transition(x.state,policy,1,100);assert.equal(y.decision.allowed,false);assert.ok(y.decision.retryAfterMs>0)});
  test(algorithm+' state not mutated',()=>{const x=transition(undefined,policy,1,0),before=JSON.stringify(x.state);transition(x.state,policy,1,0);assert.equal(JSON.stringify(x.state),before)});
  test(algorithm+' concurrent limit',async()=>{const l=new RateLimiter(new MemoryStorage({now:()=>0}),policy);const d=await Promise.all(Array.from({length:100},()=>l.consume('x')));assert.equal(d.filter(x=>x.allowed).length,5)});
  test(algorithm+' weighted concurrent limit',async()=>{const l=new RateLimiter(new MemoryStorage({now:()=>0}),policy);const d=await Promise.all(Array.from({length:30},()=>l.consume('x',2)));assert.equal(d.filter(x=>x.allowed).length,2)});
  test(algorithm+' identity isolation',async()=>{const l=new RateLimiter(new MemoryStorage({now:()=>0}),policy);await l.consume('a',5);assert.equal((await l.consume('b',5)).allowed,true)});
  test(algorithm+' namespace isolation',async()=>{const s=new MemoryStorage({now:()=>0});await new RateLimiter(s,policy,'a').consume('user',5);assert.equal((await new RateLimiter(s,policy,'b').consume('user',5)).allowed,true)});
  test(algorithm+' revision isolation',async()=>{const s=new MemoryStorage({now:()=>0});await new RateLimiter(s,policy).consume('x',5);assert.equal((await new RateLimiter(s,P(algorithm,6)).consume('x',6)).allowed,true)});
  for(const cost of [0,-1,6,1.2,NaN,Infinity])test(algorithm+' invalid cost '+cost,()=>assert.throws(()=>transition(undefined,policy,cost,0)));
  test(algorithm+' oversized key rejected',async()=>assert.rejects(new RateLimiter(new MemoryStorage(),policy).consume('x'.repeat(257))));
  test(algorithm+' full memory refuses new key',async()=>{const s=new MemoryStorage({maxKeys:1,now:()=>0});const l=new RateLimiter(s,policy);await l.consume('x',5);await assert.rejects(l.consume('y'));assert.equal((await l.consume('x')).allowed,false)});
  test(algorithm+' expired memory reclaimed',async()=>{let now=0;const s=new MemoryStorage({maxKeys:1,now:()=>now});const l=new RateLimiter(s,policy);await l.consume('x',5);now=1000;assert.equal((await l.consume('y')).allowed,true);assert.equal(s.size,1)});
}
test('fixed window uses epoch boundaries',()=>{const p=P('fixed-window');const x=transition(undefined,p,5,999);assert.equal(x.decision.resetAt,1000);assert.equal(transition(x.state,p,5,1000).decision.allowed,true)});
test('fixed window denial retry',()=>{const p=P('fixed-window');const x=transition(undefined,p,5,100);assert.equal(transition(x.state,p,1,999).decision.retryAfterMs,1)});
test('sliding window excludes exact boundary',()=>{const p=P('sliding-window');let x=transition(undefined,p,5,100);assert.equal(transition(x.state,p,1,1099).decision.allowed,false);assert.equal(transition(x.state,p,5,1100).decision.allowed,true)});
test('sliding weighted retry waits for sufficient credits',()=>{const p=P('sliding-window');let x=transition(undefined,p,2,0);x=transition(x.state,p,3,100);assert.equal(transition(x.state,p,3,500).decision.retryAfterMs,600)});
test('sliding same millisecond coalesces',()=>{const p=P('sliding-window');let x=transition(undefined,p,1,1);x=transition(x.state,p,2,1);assert.deepEqual(x.state.events,[[1,3]])});
test('sliding last event defines full reset',()=>{const p=P('sliding-window');let x=transition(undefined,p,2,10);x=transition(x.state,p,3,500);assert.equal(x.decision.resetAt,1500)});
test('sliding capacity event bound',()=>{const p=P('sliding-window',4096,10000);let s;for(let i=0;i<4096;i++)s=transition(s,p,1,i).state;assert.equal(s.events.length,4096);assert.equal(transition(s,p,1,4096).decision.allowed,false)});
test('token exact fractional refill',()=>{const p=P('token-bucket',3,1000);let x=transition(undefined,p,3,0);assert.equal(transition(x.state,p,1,333).decision.retryAfterMs,1);assert.equal(transition(x.state,p,1,334).decision.allowed,true)});
test('token maximum safe policy arithmetic',()=>{const p=P('token-bucket',1000000,86400000);let x=transition(undefined,p,1000000,0);assert.equal(transition(x.state,p,1000000,86400000).decision.allowed,true)});
test('token bucket caps idle refill',()=>{const p=P('token-bucket');let x=transition(undefined,p,5,0);x=transition(x.state,p,1,100000);assert.equal(x.decision.remaining,4)});
test('token repeated denial does not lose refill',()=>{const p=P('token-bucket',3,1000);let x=transition(undefined,p,3,0);for(let i=1;i<=333;i++)x=transition(x.state,p,1,i);assert.equal(transition(x.state,p,1,334).decision.allowed,true)});
for(const p of [null,{},P('unknown'),P('fixed-window',0),P('fixed-window',1000001),P('sliding-window',4097),P('token-bucket',1,0),P('token-bucket',1,86400001),P('fixed-window',1.5),P('fixed-window',1,NaN)])test('bad policy '+JSON.stringify(p),()=>assert.throws(()=>validatePolicy(p)));
for(const now of [-1,NaN,Infinity,0.1,Number.MAX_SAFE_INTEGER])test('bad clock '+now,()=>assert.throws(()=>transition(undefined,P('fixed-window'),1,now)));
test('direct storage policy mismatch',async()=>{const s=new MemoryStorage({now:()=>0});await s.consume('x',P('fixed-window'),1);await assert.rejects(s.consume('x',P('sliding-window'),1))});
test('policy immutable',()=>{const p=P('fixed-window'),l=new RateLimiter(new MemoryStorage(),p);p.limit=100;assert.equal(l.policy.limit,5);assert.ok(Object.isFrozen(l.policy))});
test('storage errors propagate closed',async()=>assert.rejects(new RateLimiter({consume:async()=>{throw Error('down')}},P('fixed-window')).consume('x')));
test('malformed storage decision rejects',async()=>assert.rejects(new RateLimiter({consume:async()=>({allowed:true})},P('fixed-window')).consume('x')));
test('headers round retry up',()=>{const h=rateLimitHeaders({allowed:false,limit:5,remaining:0,retryAfterMs:1001,resetAt:2500},1000);assert.equal(h.get('Retry-After'),'2');assert.equal(h.get('RateLimit-Reset'),'2')});
test('allowed response no retry header',()=>assert.equal(rateLimitHeaders({allowed:true,limit:5,remaining:4,retryAfterMs:0,resetAt:1000},0).has('Retry-After'),false));
test('429 no cache',async()=>{const r=tooManyRequests({allowed:false,limit:5,remaining:0,retryAfterMs:1,resetAt:Date.now()+100});assert.equal(r.status,429);assert.equal(r.headers.get('Cache-Control'),'no-store');assert.equal((await r.json()).error,'rate_limit_exceeded')});
test('429 rejects allowed decision',()=>assert.throws(()=>tooManyRequests({allowed:true,limit:5,remaining:4,retryAfterMs:0,resetAt:0})));
function fakeObject(){
  const data=new Map();let alarm=0,tail=Promise.resolve();
  const ctx={storage:{async get(k){return structuredClone(data.get(k))},async put(k,v){data.set(k,structuredClone(v))},async delete(k){return data.delete(k)},async setAlarm(t){alarm=t}},blockConcurrencyWhile(fn){const p=tail.then(fn);tail=p.catch(()=>{});return p}};
  return {ctx,data,get alarm(){return alarm},object:new RateLimitObject(ctx)};
}
const command=(p,cost=1)=>new Request('https://rate-limit.internal/consume',{method:'POST',body:JSON.stringify({policy:p,cost})});
test('DO consumes concurrent calls through mock storage',async()=>{const f=fakeObject(),p=P('sliding-window',5,86400000);const responses=await Promise.all(Array.from({length:50},()=>f.object.fetch(command(p))));const d=await Promise.all(responses.map(r=>r.json()));assert.equal(d.filter(x=>x.allowed).length,5);assert.ok(f.alarm>Date.now())});
test('DO persisted state survives recreation',async()=>{const f=fakeObject(),p=P('sliding-window',5,86400000);await f.object.fetch(command(p,5));const d=await (await new RateLimitObject(f.ctx).fetch(command(p))).json();assert.equal(d.allowed,false)});
test('DO alarm deletes expired bucket',async()=>{const f=fakeObject();f.data.set('bucket',{expires:0});await f.object.alarm();assert.equal(f.data.has('bucket'),false)});
test('DO alarm preserves active bucket',async()=>{const f=fakeObject();f.data.set('bucket',{expires:Date.now()+60000});await f.object.alarm();assert.equal(f.data.has('bucket'),true);assert.ok(f.alarm>Date.now())});
test('DO invalid route',async()=>assert.equal((await fakeObject().object.fetch(new Request('https://rate-limit.internal/else'))).status,404));
test('DO bad JSON',async()=>assert.equal((await fakeObject().object.fetch(new Request('https://rate-limit.internal/consume',{method:'POST',body:'{'}))).status,400));
test('DO invalid cost',async()=>assert.equal((await fakeObject().object.fetch(command(P('fixed-window'),0))).status,400));
test('DO oversize command',async()=>assert.equal((await fakeObject().object.fetch(new Request('https://rate-limit.internal/consume',{method:'POST',body:'x'.repeat(4097)}))).status,400));
test('DO storage failure propagates',async()=>{const f=fakeObject();f.ctx.storage.put=async()=>{throw Error('down')};await assert.rejects(f.object.fetch(command(P('fixed-window'))))});
test('DO adapter hashes identity and uses private command',async()=>{let name,body;const f=fakeObject();const ns={idFromName(n){name=n;return n},get(){return {async fetch(r){body=await r.clone().text();return f.object.fetch(r)}}}};const l=new RateLimiter(new DurableObjectStorage(ns),P('sliding-window',5,86400000));assert.equal((await l.consume('private-user')).allowed,true);assert.match(name,/^[a-f0-9]{64}$/);assert.ok(!body.includes('private-user'))});
test('DO adapter rejects error response',async()=>{const s=new DurableObjectStorage({idFromName:n=>n,get:()=>({fetch:async()=>new Response(null,{status:500})})});await assert.rejects(s.consume('x',P('fixed-window'),1))});
test('DO adapter rejects malformed result',async()=>{const s=new DurableObjectStorage({idFromName:n=>n,get:()=>({fetch:async()=>Response.json({allowed:true})})});await assert.rejects(s.consume('x',P('fixed-window'),1))});

test('escaped maximum length identity remains usable',async()=>{
  const l=new RateLimiter(new MemoryStorage({now:()=>0}),P('fixed-window'),'\u0000'.repeat(64));
  assert.equal((await l.consume('\u0000'.repeat(256))).allowed,true);
});
test('identities with separators cannot collide',async()=>{
  const s=new MemoryStorage({now:()=>0});
  const a=new RateLimiter(s,P('fixed-window'),'a","b');
  const b=new RateLimiter(s,P('fixed-window'),'a');
  await a.consume('c',5);
  assert.equal((await b.consume('b","c',5)).allowed,true);
});
test('exact sliding window agrees with reference model',()=>{
  const policy=P('sliding-window',25,100);
  let state,now=0,seed=123,history=[];
  for(let i=0;i<2000;i++){
    seed=(Math.imul(seed,1664525)+1013904223)>>>0;now+=seed%13;
    const cost=1+((seed>>>8)%7);
    history=history.filter(e=>e[0]>now-100);
    const used=history.reduce((sum,e)=>sum+e[1],0);
    const expected=used+cost<=25;
    const result=transition(state,policy,cost,now);
    assert.equal(result.decision.allowed,expected);
    if(expected)history.push([now,cost]);
    assert.equal(result.decision.remaining,25-history.reduce((sum,e)=>sum+e[1],0));
    state=result.state;
  }
});
test('token bucket never grants more than capacity plus refill',()=>{
  const policy=P('token-bucket',10,100);
  let state,total=0;
  for(let now=0;now<1000;now++){
    const result=transition(state,policy,1,now);
    state=result.state;
    if(result.decision.allowed)total++;
    assert.ok(total<=10+Math.floor(now/10));
  }
});
