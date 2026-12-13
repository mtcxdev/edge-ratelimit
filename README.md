# Edge Ratelimit

Dependency-free TypeScript rate limiting for edge applications. Source implementation on main; not published.

## Architecture

**Runtime:** TypeScript edge library with storage adapters.

`src/index.ts` combines versioned policies, fixed/sliding windows and token buckets with atomic storage. MemoryStorage is isolate-local; DurableObjectStorage delegates to a private SQLite-backed Durable Object. Storage failures reject consumption.

## Capabilities

Enforce weighted request budgets, report remaining capacity and retry timing, and use durable state when distributed enforcement is required.

## Get started

```sh
git clone https://github.com/mtcxdev/edge-ratelimit.git
cd edge-ratelimit
npm install
npm test
npm pack
```

## Usage

```ts
import {RateLimiter,MemoryStorage,tooManyRequests} from '@mtcxdev/edge-ratelimit';

const limiter=new RateLimiter(new MemoryStorage(),{
  algorithm:'sliding-window',
  limit:100,
  windowMs:60_000,
},'api');

const decision=await limiter.consume('verified-account-id');
if(!decision.allowed) return tooManyRequests(decision);
```

Memory storage is only atomic inside one JavaScript isolate. Instantiate it once per process, not once per request. It is not a distributed rate limiter and does not survive restarts. Its bounded map rejects new keys at capacity unless expired buckets can be reclaimed; active buckets are never evicted to make room.

## Algorithms

- Fixed window: epoch-aligned windows; may allow a burst at a boundary.
- Sliding window: exact accepted-cost log, grouped by millisecond. Denied costs never debit quota. Limited to 4096 units per window to bound storage and CPU.
- Token bucket: full initial capacity, refill at limit/windowMs, integer-credit arithmetic. Bursts up to capacity are intentional.

All accept integer weighted costs between 1 and limit. Limit up to 1,000,000 (sliding window 4096), windows 1ms to 24h. Clock rollback does not grant refill while state is retained. Reset is when a bucket fully recovers (window end, last accepted sliding entry expiration, or full token bucket); retryAfterMs is when the denied cost could fit assuming no intervening consumption. It is not a reservation. RateLimit-Limit, RateLimit-Remaining and relative RateLimit-Reset are advisory fields, with Retry-After in seconds on rejection.

## Cloudflare Workers

Use DurableObjectStorage with a private Durable Object namespace. Export RateLimitObject from the Worker, configure a SQLite-backed Durable Object class and binding, then pass the binding into the adapter. See examples/worker.ts and examples/wrangler.toml. The example uses legacy Wrangler migrations; use your project's supported configuration format. See https://developers.cloudflare.com/durable-objects/api/sqlite-storage-api/ and https://developers.cloudflare.com/durable-objects/api/namespace/.

One object is named using SHA-256 of the namespaced bucket identity and policy version. The original identity is not sent to the object, but a hash is not anonymization. The object serializes reads, writes and expiry cleanup with blockConcurrencyWhile, uses persistent storage, and schedules an alarm to remove expired state. No Workers KV adapter: eventual consistency is unsuitable for strict distributed quotas. A storage error rejects consumption; the example returns 503 rather than allowing traffic. Do not expose the object's command endpoint through an untrusted public proxy. A custom adapter must provide atomicity and equivalent semantics.

Policies and namespaces are versioned by value: changing them creates a fresh bucket. Coordinate changes across deployments. Derive identities from authenticated account IDs or trusted ingress metadata; never accept arbitrary attacker-controlled bucket IDs or trust forwarded headers without verifying the proxy. Rate limiting is not authentication, authorization, DDoS protection or a substitute for upstream request limits. High-cardinality identities and hot keys can incur costs; apply upstream abuse controls and monitor usage. Durable Object usage may be billed by Cloudflare.

## Development

```sh
npm install
npm test
npm pack --dry-run
```

Tests cover algorithms, concurrency, bounded state, weighted requests, storage failures, HTTP response helpers and a simulated Durable Object context. The simulation does not establish actual Cloudflare runtime compatibility. Live deployment and real Durable Object integration are required before release.

Verification: all 110 source-level tests passed on Node 24.22.1 against ad8fdbf, including 2,000 deterministic sliding-window reference-model transitions, token-bucket invariants and simulated Durable Object concurrency. npm and tsc are unavailable in the test sandbox; Hosted tests and package dry-run passed; real Cloudflare integration remains pending.

MIT licensed.

## Support development

This project is MIT licensed. All implemented functionality is available without a donation, paid tier or license check. If it helps you, consider [sponsoring mtcxdev on GitHub](https://github.com/sponsors/mtcxdev) to support maintenance, documentation and future improvements. Sponsorship is entirely optional.
