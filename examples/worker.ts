import {RateLimiter,DurableObjectStorage,RateLimitObject,tooManyRequests,rateLimitHeaders,type DurableNamespace} from '@mtcxdev/edge-ratelimit';
export {RateLimitObject};
interface Env { LIMITS:DurableNamespace }
export default {
  async fetch(request:Request,env:Env):Promise<Response>{
    // Example assumes Cloudflare supplies this header at trusted ingress.
    // For authenticated routes prefer the verified account ID.
    const ip=request.headers.get('CF-Connecting-IP');
    if(!ip)return new Response('Identity unavailable',{status:400});
    const limiter=new RateLimiter(new DurableObjectStorage(env.LIMITS),{algorithm:'sliding-window',limit:100,windowMs:60000},'api');
    try {
      const result=await limiter.consume(ip);
      if(!result.allowed)return tooManyRequests(result);
      return new Response('OK',{headers:rateLimitHeaders(result)});
    }catch{
      return new Response('Rate limiter unavailable',{status:503,headers:{'Cache-Control':'no-store'}});
    }
  }
};
