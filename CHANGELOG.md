# Changelog

## Unreleased

- **Fixed — a failing hook costs no response.** An `on_change` that raises is logged and ignored, like an
  `observe_limits` callback. Before, it turned a finished 200 into an exception, and raised during a throttle it
  left the paused queue asleep for good. `LimitedTransport` also returns the response when a custom limiter's
  `record_success` / `record_throttle` raises (logged), and closes it when the request is cancelled there.
- **Fixed — the pause lasts as long as the server asked.** A `retry_after` above `max_retry_after` was dropped
  for the 30 s `cooldown_seconds`; it now waits `max_retry_after` and logs a warning. The default maximum goes
  from 60 s to 600 s, so `Retry-After: 120` waits 120 s. A longer ask that arrives inside an open window extends
  the pause without a second cut. `LimitedTransport` also reads `Retry-After` given as an HTTP-date, and no longer
  drops a valid `retry-after` because `retry-after-ms` beside it is unreadable.
- **Fixed — `TokenBudget` admits in arrival order.** Small requests that kept arriving could hold a large one
  back forever. A refund from `adjust` now wakes the waiting request at once. A budget belongs to one event loop.
- MIT license; CI runs lint and tests on Python 3.11 and 3.13; the README installs from git.
- **Background lanes:** `PartitionedLimiter(limiter, shares, background=[...])` names the lanes whose work
  nobody waits on. Callers of the limiter itself and every other lane take a freed permit ahead of them, a
  throttle pauses them alone while they have calls in flight to shed, and calls they have in flight at a cut
  no longer take the part their share leaves the others. Lanes not named behave as before. Each lane's
  snapshot gains `paused`.
- **`hyperlimit.httpx2`** (extra `hyperlimit[httpx2]`): `LimitedTransport` for httpx2 clients, which
  anthropic 1.x requires (`AsyncAnthropic(http_client=httpx.AsyncClient(...))` raises TypeError). Same lane
  semantics, `hold`, `max_wait`, `governing_limiter`; the shared logic moved to a private module.
- **Changed — growth needs load.** A success counts toward the next
  increase only while demand (permits held plus callers waiting) fills at
  least `growth_threshold` of the limit (default `0.5`, Netflix `AIMDLimit`'s
  guard). Before, a lane succeeding one call at a time crept to `cap` and
  fired its next burst into a 429 storm. `growth_threshold=0` restores the
  old counting.
- Bounded waits: `max_wait` on `AdaptiveLimiter` (and per call on
  `acquire` / `Lane.acquire`) raises `AdmissionTimeout` — a `TimeoutError`
  with `waited`, `queued`, `limit`, `limiter`, `lane` — instead of waiting
  forever. On a lane one deadline covers the reserve and the shared permit.
- Telemetry: `observe_limits(fn)` scopes a callback to the current task
  (hypercache's `observe_cache` shape) and receives `Admitted`, `TimedOut`,
  `Released`, `LimitChanged` and `Throttled` events. `name=` labels a
  limiter; `waiting` joins `limit` / `active` and the snapshots.
- `LimitedTransport(hold="body")` keeps the permit until the response body
  closes, so streamed responses are counted. `"headers"` stays the default.
- `LimitedTransport(max_wait=)` bounds one client's wait per HTTP attempt,
  overriding the limiter's default, so clients sharing one lane (live chat,
  background work) wait differently without splitting the quota. Needs a
  `BoundedLimiter` (`acquire(max_wait=)` + `release()`); anything else is
  refused at construction.
- README: 429s that are not about capacity (spend caps without
  `retry-after`).

## 0.3.0 — 2026-08-10

- `hyperlimit.httpx`: HTTP admission module — `LimitedTransport` takes one
  permit per HTTP attempt and reads verdicts off the wire (429 records a
  throttle with the parsed `Retry-After`, `<400` records a success, other
  statuses and transport failures teach nothing); `retry_after_from` parses
  `retry-after-ms` / `retry-after` headers; `governing_limiter` answers
  "which limiter admits this client?" through a wrapper chain. Shipped as an
  optional extra (`hyperlimit[httpx]`); the core stays zero-dependency and
  `import hyperlimit` never imports httpx.
- Versions the previously unreleased `RequestPacer` (requests-per-second
  admission via a capacity-one token bucket), which landed after 0.2.0
  without a release.

## 0.2.0

- Throttle response: cooldown window absorbs a burst into one cut, pauses
  new admissions, honors sane server `retry_after`; `jitter` de-synchronizes
  parallel resumers.
- Growth modes: `growth="fixed"` (default) and `growth="sqrt"`.
- `TokenBudget`: continuous-refill token bucket for per-minute quotas.
- `PartitionedLimiter`: named lanes with reserved shares of one adaptive
  limit, one AIMD loop, one pause.

## 0.1.0

- `AdaptiveLimiter`: adaptive (AIMD) asyncio concurrency limiter — additive
  increase on recorded successes, multiplicative decrease on recorded
  throttles, injectable clock/sleep/rng.
