/** A bounded, dependency-free rate limiter. Storage is responsible for atomic consumption. */
export type Algorithm = 'fixed-window' | 'sliding-window' | 'token-bucket';
export type Policy = { algorithm: Algorithm; limit: number; windowMs: number };
export type Decision = { allowed: boolean; limit: number; remaining: number; retryAfterMs: number; resetAt: number };
export type State = {
  policy: Policy; last: number; expires: number;
  used?: number; start?: number; events?: [number,number][]; credits?: number;
};
export interface Storage {
  /** Atomically read, update and persist one bucket. Reject on storage failure. */
  consume(key: string, policy: Policy, cost: number): Promise<Decision>;
}
const MAX_WINDOW = 86_400_000;
const MAX_LIMIT = 1_000_000;
const MAX_SLIDING = 4096;
const MAX_TIME = Number.MAX_SAFE_INTEGER - 2*MAX_WINDOW;
function integer(n: unknown,min:number,max:number): n is number {
  return typeof n==='number'&&Number.isSafeInteger(n)&&n>=min&&n<=max;
}
export function validatePolicy(p:Policy):Policy {
  if(!p||!['fixed-window','sliding-window','token-bucket'].includes(p.algorithm)||
    !integer(p.limit,1,p.algorithm==='sliding-window'?MAX_SLIDING:MAX_LIMIT)||
    !integer(p.windowMs,1,MAX_WINDOW)) throw new RangeError('Invalid rate-limit policy');
  return {algorithm:p.algorithm,limit:p.limit,windowMs:p.windowMs};
}
function validateCost(p:Policy,cost:number) {
  if(!integer(cost,1,p.limit))throw new RangeError('Cost must be an integer between 1 and limit');
}
function clock(now:number):number {
  if(!integer(now,0,MAX_TIME))throw new RangeError('Invalid clock');
  return now;
}
function same(a:Policy,b:Policy):boolean {
  return a.algorithm===b.algorithm&&a.limit===b.limit&&a.windowMs===b.windowMs;
}
function validKey(k:string) {
  if(typeof k!=='string'||!k.length||k.length>2048)throw new RangeError('Bucket key must contain 1–2048 characters');
}
/** Pure transition; never mutates the supplied state. A clock rollback cannot refill a bucket. */
export function transition(previous:State|undefined,policy:Policy,cost:number,wallNow:number):{state:State;decision:Decision} {
  const p=validatePolicy(policy);validateCost(p,cost);clock(wallNow);
  if(previous&&!same(previous.policy,p))throw new Error('Bucket policy mismatch');
  const now=Math.max(wallNow,previous?.last??0);
  const old=previous&&previous.expires>now?previous:undefined;
  const {limit,windowMs}=p;
  let state:State,allowed:boolean,remaining:number,retryAt=now,resetAt:number;
  if(p.algorithm==='fixed-window'){
    const start=Math.floor(now/windowMs)*windowMs;
    let used=old&&old.start===start?old.used!:0;
    allowed=used+cost<=limit;
    if(allowed)used+=cost;
    remaining=limit-used;resetAt=start+windowMs;
    if(!allowed)retryAt=resetAt;
    state={policy:p,last:now,expires:resetAt,start,used};
  }else if(p.algorithm==='sliding-window'){
    const events=(old?.events??[]).filter(e=>e[0]>now-windowMs);
    let used=events.reduce((sum,e)=>sum+e[1],0);
    allowed=used+cost<=limit;
    if(allowed){
      const last=events.at(-1);
      if(last&&last[0]===now)events[events.length-1]=[now,last[1]+cost];
      else events.push([now,cost]);
      used+=cost;
    }
    remaining=limit-used;
    if(!allowed){
      let freed=remaining;
      for(const e of events){freed+=e[1];if(freed>=cost){retryAt=e[0]+windowMs;break;}}
    }
    resetAt=(events.at(-1)?.[0]??now)+windowMs;
    state={policy:p,last:now,expires:resetAt,events};
  }else{
    // Integer credits: one token costs windowMs credits, refill limit credits/ms.
    // Products remain inside Number's safe integer range under policy bounds.
    const maximum=limit*windowMs;
    const elapsed=old?Math.min(windowMs,now-old.last):windowMs;
    let credits=old?Math.min(maximum,old.credits!+elapsed*limit):maximum;
    const price=cost*windowMs;
    allowed=credits>=price;
    if(allowed)credits-=price;
    remaining=Math.floor(credits/windowMs);
    if(!allowed)retryAt=now+Math.ceil((price-credits)/limit);
    resetAt=now+Math.ceil((maximum-credits)/limit);
    state={policy:p,last:now,expires:resetAt,credits};
  }
  return {state,decision:{allowed,limit,remaining,retryAfterMs:allowed?0:Math.max(1,retryAt-wallNow),resetAt}};
}
/** Single-process only. Full stores refuse new active keys rather than evicting quotas. */
export class MemoryStorage implements Storage {
  private readonly states=new Map<string,State>();
  private readonly maxKeys:number;
  private readonly now:()=>number;
  constructor(options:{maxKeys?:number;now?:()=>number}={}){
    this.maxKeys=options.maxKeys??10000;this.now=options.now??Date.now;
    if(!integer(this.maxKeys,1,100000))throw new RangeError('Invalid maxKeys');
  }
  get size(){return this.states.size;}
  async consume(key:string,policy:Policy,cost:number):Promise<Decision>{
    validKey(key);const p=validatePolicy(policy);validateCost(p,cost);
    const now=clock(this.now());
    // No await between read and write; atomic within one JS isolate.
    const previous=this.states.get(key);
    if(!previous&&this.states.size>=this.maxKeys){
      for(const [k,v] of this.states)if(v.expires<=now)this.states.delete(k);
      if(this.states.size>=this.maxKeys)throw new Error('Rate-limit storage capacity exceeded');
    }
    const next=transition(previous,p,cost,now);
    this.states.set(key,next.state);
    return next.decision;
  }
}
/** Structural Cloudflare interfaces keep the library free of runtime dependencies. */
export interface DurableNamespace {
  idFromName(name:string):unknown;
  get(id:any):{fetch(input:Request):Promise<Response>};
}
export interface DurableStorage {
  get<T>(key:string):Promise<T|undefined>;
  put<T>(key:string,value:T):Promise<void>;
  delete(key:string):Promise<boolean>;
  setAlarm(time:number):Promise<void>;
}
export interface DurableContext {
  storage:DurableStorage;
  blockConcurrencyWhile<T>(callback:()=>Promise<T>):Promise<T>;
}
async function digest(key:string):Promise<string>{
  const hash=await globalThis.crypto.subtle.digest('SHA-256',new TextEncoder().encode(key));
  return Array.from(new Uint8Array(hash),v=>v.toString(16).padStart(2,'0')).join('');
}
function verifyDecision(value:unknown,p:Policy):Decision{
  if(!value||typeof value!=='object')throw new Error('Invalid storage response');
  const d=value as Decision;
  if(typeof d.allowed!=='boolean'||d.limit!==p.limit||!integer(d.remaining,0,p.limit)||
    !integer(d.retryAfterMs,0,Number.MAX_SAFE_INTEGER)||!integer(d.resetAt,0,Number.MAX_SAFE_INTEGER)||
    (d.allowed?d.retryAfterMs!==0:d.retryAfterMs===0))throw new Error('Invalid storage response');
  return {allowed:d.allowed,limit:d.limit,remaining:d.remaining,retryAfterMs:d.retryAfterMs,resetAt:d.resetAt};
}
/** One globally coordinated object per logical bucket. Only call via a private binding. */
export class DurableObjectStorage implements Storage {
  constructor(private readonly namespace:DurableNamespace){}
  async consume(key:string,policy:Policy,cost:number):Promise<Decision>{
    validKey(key);const p=validatePolicy(policy);validateCost(p,cost);
    const name=await digest(key);
    const stub=this.namespace.get(this.namespace.idFromName(name));
    // Never send the original identity, request payload, or headers to storage.
    const response=await stub.fetch(new Request('https://rate-limit.internal/consume',{
      method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({policy:p,cost})
    }));
    if(!response.ok)throw new Error('Rate-limit storage unavailable');
    return verifyDecision(await response.json(),p);
  }
}
/** Export this class from the Worker and bind it as a SQLite-backed Durable Object. */
export class RateLimitObject {
  constructor(private readonly ctx:DurableContext, _env?:unknown){}
  async fetch(request:Request):Promise<Response>{
    if(request.method!=='POST'||new URL(request.url).pathname!=='/consume')return new Response(null,{status:404});
    let policy:Policy,cost:number;
    try{
      const text=await request.text();
      if(text.length>4096)throw new Error('Oversized command');
      const input=JSON.parse(text);
      policy=validatePolicy(input.policy);cost=input.cost;validateCost(policy,cost);
    }catch{return new Response('Invalid command',{status:400});}
    // Serialize consume and cleanup, including the async storage operations.
    // Schedule expiry before persisting; a failed alarm must not silently
    // create permanent storage. Failed writes may leave a harmless alarm.
    const decision=await this.ctx.blockConcurrencyWhile(async()=>{
      const previous=await this.ctx.storage.get<State>('bucket');
      const next=transition(previous,policy,cost,Date.now());
      await this.ctx.storage.setAlarm(next.state.expires);
      await this.ctx.storage.put('bucket',next.state);
      return next.decision;
    });
    return Response.json(decision);
  }
  async alarm():Promise<void>{
    await this.ctx.blockConcurrencyWhile(async()=>{
      const state=await this.ctx.storage.get<State>('bucket');
      if(!state)return;
      if(state.expires<=Date.now())await this.ctx.storage.delete('bucket');
      else await this.ctx.storage.setAlarm(state.expires);
    });
  }
}
export class RateLimiter {
  readonly policy:Readonly<Policy>;
  constructor(private readonly storage:Storage, policy:Policy, private readonly namespace='default'){
    this.policy=Object.freeze(validatePolicy(policy));
    if(typeof namespace!=='string'||!namespace.length||namespace.length>64)throw new RangeError('Invalid namespace');
  }
  async consume(key:string,cost=1):Promise<Decision>{
    if(typeof key!=='string'||!key.length||key.length>256)throw new RangeError('Identity must contain 1–256 characters');
    validateCost(this.policy,cost);
    // Explicit policy revision: changing policy starts a new bucket.
    const name=JSON.stringify([this.namespace,this.policy.algorithm,this.policy.limit,this.policy.windowMs,key]);
    validKey(name);
    return verifyDecision(await this.storage.consume(name,this.policy,cost),this.policy);
  }
}
/** Advisory RateLimit fields. Retry-After is only emitted on a denied request. */
export function rateLimitHeaders(result:Decision,now=Date.now()):Headers {
  const headers=new Headers({
    'RateLimit-Limit':String(result.limit),
    'RateLimit-Remaining':String(result.remaining),
    'RateLimit-Reset':String(Math.max(0,Math.ceil((result.resetAt-now)/1000)))
  });
  if(!result.allowed)headers.set('Retry-After',String(Math.max(1,Math.ceil(result.retryAfterMs/1000))));
  return headers;
}
export function tooManyRequests(result:Decision):Response{
  if(result.allowed)throw new Error('Cannot return 429 for an allowed request');
  const headers=rateLimitHeaders(result);
  headers.set('content-type','application/json');
  headers.set('cache-control','no-store');
  return new Response(JSON.stringify({error:'rate_limit_exceeded'}),{status:429,headers});
}
