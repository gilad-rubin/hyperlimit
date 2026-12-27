# hyperlimit

Adaptive (AIMD) concurrency limiter for asyncio — TCP congestion control for
your provider calls. Instead of configuring the "right" concurrency constant,
the limiter discovers it: **additive increase** (+1 permit after N clean
completions) while work succeeds, **multiplicative decrease** (halve, with a
floor and a cool-down) when the workload reports a throttle signal (429s,
connection storms).

Born from a production incident: a fixed per-batch limit of 3 multiplied into
~30 concurrent jobs across parallel batches, drew a rate-limit storm,
and the "safe" manual fallback left throughput on the table. The right limit
moves with the provider's load — so probe for it.

This demo runs as is, with no API key and no network: `FakeProvider` serves 4
calls at once and answers 429 to the rest. The limiter is never told that
number. [Install](#install) hyperlimit, save this as `demo.py`, and run
`uv run python demo.py`, or `python demo.py` if you used `pip`:

```python
import asyncio

from hyperlimit import AdaptiveLimiter


class FakeProvider:
    def __init__(self, capacity):
        self.capacity = capacity
        self.active = 0

    async def call(self):
        if self.active >= self.capacity:
            return 429
        self.active += 1
        await asyncio.sleep(0.01)
        self.active -= 1
        return 200


def show(old, new, reason):
    print(f"limit {old} -> {new} ({reason})")


async def main():
    provider = FakeProvider(capacity=4)
    limiter = AdaptiveLimiter(
        initial=2, floor=1, cap=12, successes_per_increase=10, on_change=show
    )

    async def work():
        while True:
            async with limiter:  # holds one permit
                status = await provider.call()
            if status == 200:
                await limiter.record_success()  # +1 permit after 10 of these
                return status
            await limiter.record_throttle(retry_after=0.1)  # halve, then pause 0.1 s

    results = await asyncio.gather(*(work() for _ in range(48)))
    print(f"{results.count(200)} of {len(results)} calls succeeded")


asyncio.run(main())
```

```text
limit 2 -> 3 (additive-increase)
limit 3 -> 4 (additive-increase)
limit 4 -> 5 (additive-increase)
limit 5 -> 2 (multiplicative-decrease)
limit 2 -> 3 (additive-increase)
48 of 48 calls succeeded
```

The limit climbs until a fifth concurrent call draws a 429. It then halves,
waits out the `retry_after`, and starts climbing again. The throttled call
retries, so none are lost. With a real provider, replace `provider.call()` with
your request and pass the server's `Retry-After` in seconds.

- Zero dependencies, asyncio-native.
- The permit (`async with`) and the verdict (`record_success` /
  `record_throttle`) are deliberately separate: the caller decides what
  counts as a throttle signal.
- `on_change(old, new, reason)` hook for logging limit moves; one that raises
  is logged and ignored.
- Injectable `clock`, `sleep`, and `rng` for deterministic tests.

## Install

hyperlimit is not on PyPI; install it from this repository (Python 3.11 or newer).
Start a project with `uv` (in a project you already have, run only `uv add`):

```bash
uv init --python 3.13 hyperlimit-demo && cd hyperlimit-demo
uv add git+https://github.com/gilad-rubin/hyperlimit.git
```

Or use `pip`, in a virtual environment:

```bash
pip install git+https://github.com/gilad-rubin/hyperlimit.git
```

The HTTP transports are optional extras, `httpx` and `httpx2`:

```bash
uv add "hyperlimit[httpx] @ git+https://github.com/gilad-rubin/hyperlimit.git"
# or
pip install "hyperlimit[httpx] @ git+https://github.com/gilad-rubin/hyperlimit.git"
```

## Next

- To limit real HTTP calls, go to [HTTP admission (httpx)](#http-admission-httpx); to tune the limiter, read on from [Throttle response](#throttle-response).
- The core API is listed in [`src/hyperlimit/__init__.py`](https://github.com/gilad-rubin/hyperlimit/blob/main/src/hyperlimit/__init__.py); the HTTP transports are in `hyperlimit.httpx` and `hyperlimit.httpx2`.

## Throttle response

A throttle opens a **cooldown window** that does three things at once:

- absorbs further throttles from the same burst into one cut (one storm,
  one halving — not a freefall);
- **pauses new admissions** until it ends — queued waiters stop firing into
  the storm; permits already held keep running (`pause_on_throttle=False`
  restores halve-only behavior);
- lasts as long as the server asked when the caller passes its
  `retry_after`, up to `max_retry_after` (default 600 s): a longer ask waits
  the maximum and logs a warning. Without one, or with a value that names no
  wait (zero, negative, not finite), it lasts `cooldown_seconds`. A longer
  `retry_after` from the same burst extends the pause without a second cut.

`jitter=0.1` stretches each window by up to 10 % (via the injectable `rng`)
so parallel lanes or processes don't resume in lockstep.

## Growth modes

`growth="fixed"` (default) adds one permit per increase. `growth="sqrt"`
adds `max(1, int(sqrt(limit)))` — ramps a wide lane fast while staying
gentle near small limits (Envoy's headroom heuristic).

## Growth needs load

A success counts toward the next increase only while the limit is actually
in use: demand — permits held plus callers waiting — must fill at least
`growth_threshold` of the limit (default `0.5`, Netflix `AIMDLimit`'s
`inflight * 2 >= limit`). A quiet lane that succeeds one call at a time has
shown nothing about capacity, so it stays put instead of creeping to `cap`
and firing the next burst into a storm. `growth_threshold=0` counts every
success.

## Bounded waits

A wait can outlive the request it serves — a gateway that gives up at 240 s,
a client at 480 s. `max_wait` bounds it:

```python
from hyperlimit import AdaptiveLimiter, AdmissionTimeout

limiter = AdaptiveLimiter(initial=4, cap=16, max_wait=30.0)

try:
    async with limiter:
        ...
except AdmissionTimeout as busy:
    tell_the_user(f"busy, try again ({busy.queued} ahead)")
```

Past `max_wait` seconds — the limit full, or admissions paused by a
throttle — `acquire` raises `AdmissionTimeout` (a `TimeoutError` carrying
`waited`, `queued`, `limit`, `limiter` and `lane`) and holds nothing.
`acquire(max_wait=...)` overrides the limiter's `max_wait` for one call. A
limiter built without `max_wait` waits forever; `None` per call keeps the
limiter's own setting.

Behind `LimitedTransport`, `max_wait=` on the transport bounds one client's
waits and overrides the limiter's default. Clients sharing one limiter —
one quota — can then wait differently: a live chat client gives up while a
background client waits its turn, without splitting the lane.

```python
lane = AdaptiveLimiter(initial=4, cap=16)  # one lane per credential
chat = httpx.AsyncClient(transport=LimitedTransport(limiter=lane, max_wait=30.0))
batch = httpx.AsyncClient(transport=LimitedTransport(limiter=lane))  # waits its turn
```

With `max_wait=`, the transport needs a limiter with `acquire(max_wait=)` and `release()` —
`AdaptiveLimiter` or a lane (the `hyperlimit.httpx.BoundedLimiter`
protocol); a limiter without them is refused at construction. The bound is
per HTTP attempt, and an SDK may retry it: the OpenAI Python SDK retries
any non-httpx error from its transport (`max_retries`, default 2) and then
raises `APIConnectionError` with the `AdmissionTimeout` as its `__cause__`.
Size `max_wait` per attempt, or turn that client's SDK retries off.

## Telemetry

`observe_limits` installs a callback for the current task, so a request or
workflow run collects the admissions it caused:

```python
from hyperlimit import AdaptiveLimiter, Admitted, observe_limits

lane = AdaptiveLimiter(initial=4, cap=16, name="parse")

with observe_limits(span_events.append):
    async with lane:
        ...
# Admitted(limiter="parse", lane=None, waited=0.0, queued=0, limit=4, active=1), Released(...)
```

Events: `Admitted` and `TimedOut` (`waited` seconds, `queued` callers
already waiting on arrival), `Released`, `LimitChanged` (old, new, reason)
and `Throttled` (`window` opened, or `None` when absorbed into an open one).
Each is emitted in the task that caused it; nothing is built while no
observer is installed, and an observer that raises is logged and ignored.
`name=` labels a limiter's events. `on_change` remains for a process-wide
limit log.

## TokenBudget

LLM providers throttle on tokens-per-minute more than on concurrency, so a
permit count alone admits bursts the quota cannot absorb. `TokenBudget` is a
continuous-refill bucket to hold beside the permits:

```python
from hyperlimit import TokenBudget

budget = TokenBudget(tokens_per_minute=90_000)

async def call(request):
    estimate = estimate_tokens(request)
    await budget.spend(estimate)          # waits for refill when dry
    response = await provider(request)
    budget.adjust(estimate - response.usage.total_tokens)  # reconcile
```

Requests are admitted in the order they asked, so a stream of small ones cannot
keep a large one waiting. A request bigger than a full bucket is admitted when
the bucket is full and leaves a debt, which honestly delays followers instead
of deadlocking. A refund from `adjust` counts at once. Create one budget per
event loop.

## RequestPacer

When a provider quota is requests per second rather than concurrent work,
`RequestPacer` admits at a steady rate without holding a permit for the
operation's lifetime:

```python
from hyperlimit import RequestPacer

pacer = RequestPacer(requests_per_second=15)

async def submit(request):
    await pacer.acquire()
    return await provider.submit(request)
```

Its capacity-one token bucket allows one request immediately after idle time,
then spaces concurrent callers evenly. Injectable `clock` and `sleep` keep
rate contracts deterministic in tests.

## HTTP admission (httpx)

For HTTP workloads the right place to hold a permit is the transport: SDK
clients retry internally, so gating the outer call holds one permit across
every attempt and backoff sleep — and the intermediate 429s, the ones that
carry `Retry-After`, never reach the limiter. `hyperlimit.httpx` (the
optional extra `hyperlimit[httpx]`, see [Install](#install); the core stays zero-dependency)
admits one permit per HTTP attempt and reads verdicts off the wire:

```python
import httpx
from hyperlimit import AdaptiveLimiter
from hyperlimit.httpx import LimitedTransport

limiter = AdaptiveLimiter(initial=3, floor=1, cap=12)
client = httpx.AsyncClient(transport=LimitedTransport(limiter=limiter))

response = await client.post("https://api.example.com/v1/things", json=payload)
```

Every 429 records a throttle with the parsed `Retry-After` (`retry-after-ms`
wins over `retry-after`, which may be seconds or an HTTP-date), every `<400` response
records a success, and anything else — a rejected request, a 5xx, a
transport failure — teaches the limiter nothing: a bad request is not
evidence about capacity. If recording a verdict fails, the error is logged and
the response still reaches you. Any object with the permit and verdict methods
works as the `limiter` — an `AdaptiveLimiter`, a `PartitionedLimiter` lane,
or your own wrapper (`hyperlimit.httpx.Limiter` is the protocol).

Anthropic SDK 1.x requires an httpx2 client, which rejects an httpx transport (`TypeError`). Use
`hyperlimit.httpx2.LimitedTransport` there (extra `hyperlimit[httpx2]`): same arguments and semantics,
`http_client=httpx2.AsyncClient(transport=LimitedTransport(limiter=lane))`.

By default the permit covers connect, send, and response headers; reading
the body is not gated. A streamed response — a chat answer arriving over
many seconds — then runs uncounted. `hold="body"` keeps the permit until
the body is closed (read to the end, closed early, or abandoned through an
error or cancellation):

```python
client = httpx.AsyncClient(transport=LimitedTransport(limiter=limiter, hold="body"))
```

httpx closes the body on a plain request and when a `client.stream(...)`
block exits; a stream that is never closed keeps its permit. Verdicts still
come from the status code as soon as headers arrive.

**Not every 429 is about capacity.** Some providers answer 429 when a spend
cap or quota is exhausted — Anthropic does, without `retry-after`. The
transport cannot tell that from a rate limit, so the lane halves to its
floor and pauses for `cooldown_seconds` on each retry. Harmless — nothing
would succeed anyway — but it reads like a throttling storm in logs and
telemetry. Recognise spend-cap errors in your own error handling and stop
retrying them there.

`governing_limiter(client)` answers "which limiter admits this client's
attempts?" by best-effort introspection through wrapper chains (caching
proxy → SDK client → httpx client → transport), so "was the limiter
actually wired?" stays checkable. It does not check `proxy=` or `mounts=` routes.

### TLS, proxies, HTTP/2 and pool limits

Configure the connection on the **inner** transport. Once a client gets
`transport=LimitedTransport(...)`, httpx and httpx2 do not forward the
client's own `verify`, `cert`, `http1` / `http2`, `limits` or `trust_env` to
it, and they stop reading proxies from the environment (`HTTPS_PROXY`,
`NO_PROXY`, ...). Nothing warns you: `LimitedTransport` without
`transport=` wraps a default `AsyncHTTPTransport()`.

```python
import ssl

ctx = ssl.create_default_context(cafile="ca.pem")
ctx.load_cert_chain("client.pem", "client.key")  # only for mutual TLS

inner = httpx.AsyncHTTPTransport(
    verify=ctx,
    proxy="http://proxy.internal:8080",
    http2=True,  # needs httpx[http2]
    limits=httpx.Limits(max_connections=50),
)
client = httpx.AsyncClient(
    transport=LimitedTransport(limiter=limiter, transport=inner),
    headers={"x-app": "demo"},  # headers and timeout stay on the client
    timeout=30.0,
)
```

**A client-level `proxy=` or `mounts=` can bypass the limiter.** httpx sends
every request that matches one through a separate transport, so it takes no
permit and its 429s are never recorded. `governing_limiter(client)` cannot
see this: it checks only the client's default transport and still returns
the limiter. Put the proxy on the inner transport as above, and wrap each
mounted route yourself:

```python
client = httpx.AsyncClient(
    transport=LimitedTransport(limiter=limiter, transport=inner),
    mounts={
        "https://eu.example.com": LimitedTransport(
            limiter=limiter, transport=httpx.AsyncHTTPTransport(verify=ctx)
        ),
    },
)
```

For an httpx2 client the pattern is the same, with `httpx2` in place of
`httpx` and `hyperlimit.httpx2.LimitedTransport`.

## PartitionedLimiter

Lanes that share one provider quota must not run independent AIMD loops —
one lane's throttle teaches the other nothing, so it keeps pushing into the
same storm and both oscillate. `PartitionedLimiter` keeps ONE limiter (one
limit, one loop, one pause) and gives each lane a reserved share of it,
recomputed from the live limit at every admission:

```python
from hyperlimit import AdaptiveLimiter, PartitionedLimiter

shared = PartitionedLimiter(
    AdaptiveLimiter(initial=10, floor=2, cap=20),
    shares={"chat": 0.8, "embeddings": 0.2},
)
chat = shared.lane("chat")

async with chat:                      # bounded by the chat reserve AND the total
    response = await provider(request)
await chat.record_success()           # verdicts feed the one shared loop
```

Reserves are strict, not work-conserving; size the parent floor at or above
the lane count so every lane keeps a live reserve. A caller waiting for its
lane's reserve counts as load on the shared limit, and a lane's `max_wait`
(the parent's by default) covers both waits — the reserve, then the shared
permit — as one deadline.

### Background lanes

Work nobody waits on should give way to a person who does. Name its lane in
`background`, and let the live callers draw from the limiter itself, which
they may use whole:

```python
quota = AdaptiveLimiter(initial=16, floor=3, cap=64)
batch = PartitionedLimiter(quota, {"batch": 0.75}, background=["batch"]).lane("batch")

live_client = httpx.AsyncClient(transport=LimitedTransport(limiter=quota))
batch_client = httpx.AsyncClient(transport=LimitedTransport(limiter=batch))
```

- **Admission:** a freed permit goes to a waiting live caller first, however
  long the background has been waiting. While live callers keep the whole
  limit busy, the background waits.
- **Throttle:** the one limit is cut as always, but only the background
  pauses, whichever side drew the throttle. Live callers pause too when a
  call they sent after that is throttled (a second cut: shedding was not
  enough), or when the background had no call in flight to shed.
- **After a cut:** background calls already in flight can exceed the
  background's new share. Live callers are still admitted into the part that
  share leaves them, so for a moment the calls in flight can exceed the new
  limit; the background waits until it is back inside its share.
- **Growth:** a paused background queue is not demand, so a few live
  successes do not raise the limit on its account.

`snapshot()["lanes"][name]["paused"]` says which lanes are paused. Choose
`floor` so that the background's share of it, `max(1, round(share * floor))`,
stays below `floor`: that is what leaves live callers a permit at every width.

## License

MIT, see [LICENSE](LICENSE).
