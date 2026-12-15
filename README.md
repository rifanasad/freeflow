# freeflow

An OpenAI-compatible gateway, written in 100% Rust, that gives a local client
effectively unlimited access to **free** model tiers by treating every rate
limit as a variable it can move:

- **per-IP limits** → a rotating pool of free egress proxies; on `429`/`403`/`5xx` the attempt moves to another proxy, and a proxy that answers `429` is parked for a cooldown;
- **dead proxies** → every endpoint is probed before it may be leased, a transport failure parks it at once, and the gateway falls back to direct egress while the pool is still unproven;
- **per-model limits** → the virtual `auto` model expands to an ordered candidate chain and falls through to the next free model when one is exhausted;
- **per-account limits** → requests carry a fresh OpenCode CLI identity (project id + session id) per attempt;
- **per-egress rpm** → a token bucket per proxy key spaces attempts out *before* the upstream answers `429`;
- **duplicate prompts** → non-streaming completions are cached (TTL) and identical concurrent requests are coalesced into one upstream call (singleflight);
- **streaming** → the client only gets a committed `200` after the first upstream chunk arrived, so a dead proxy never produces a half-open SSE stream.

All building and testing happens in GitHub Actions on this public repo; nothing is compiled locally on the client.

## Endpoints

| Route | Description |
| --- | --- |
| `POST /v1/chat/completions` | OpenAI-compatible chat completions (streaming and not) |
| `GET /v1/models` | Live catalog plus the virtual `auto` model |
| `GET /v1/models/*id` | One model entry (accepts `oc/...` and `kilo/...` ids) |
| `GET /healthz` | Liveness |
| `GET /readyz` | Readiness (catalog populated, egress available) |
| `GET /metrics` | Prometheus text exposition |
| `GET /admin/stats` | Counters + component state (bearer-protected when `admin_token` is set) |
| `POST /admin/reload` | Reload the config file without restart |
| `POST /admin/refresh` | Refresh proxy lists and model catalog now |
| `GET /admin/proxies` | Proxy health snapshot |

Every completion response carries `x-freeflow-model` (which candidate produced it) and, for non-streaming replies, `x-freeflow-cache: hit|miss`.

## Run

```sh
freeflow --check                 # validate freeflow.toml (or defaults)
freeflow                         # serve on 127.0.0.1:8790
freeflow --config my.toml        # custom config
```

Point your OpenAI-compatible client at `http://127.0.0.1:8790/v1` and use model `auto` (or any `oc/...` / `kilo/...` id). Example:

```sh
curl -sS http://127.0.0.1:8790/v1/chat/completions \
  -H 'content-type: application/json' \
  -d '{"model":"auto","messages":[{"role":"user","content":"hi"}],"max_tokens":32}'
```

Configuration: `config.example.toml` documents every field; environment overrides are `FREEFLOW_BIND`, `FREEFLOW_ADMIN_TOKEN`, `FREEFLOW_DIRECT`, `FREEFLOW_RPM`, `FREEFLOW_PROXY_SOURCES`, `FREEFLOW_PROBE_URL`, `FREEFLOW_REQUIRE_VERIFIED`, `FREEFLOW_PROBE_BATCH`, `FREEFLOW_TRANSPORT_RETRY_SECS`, `FREEFLOW_MODELS`, plus `RUST_LOG`.

## How it stays fast and unblocked

- One reqwest client per proxy, cached and bounded; direct client for control traffic.
- Attempt ladder: `max_candidates` models × `attempts_per_model` attempts, each on a different scored proxy (latency, inflight, failure penalty), with exponential backoff capped by `max_backoff_ms` and an overall budget of `request_timeout_secs`.
- Proxy lists from multiple free sources, deduplicated, public-IP-only (loopback/RFC1918 rejected), swept continuously.
- **Verified pool**: list membership is not liveness. A background sweep probes the whole pool in bounded batches (`probe_batch`, `probe_concurrency` at once, `probe_timeout_secs` each) against `probe_url`; `200`, `401`, `403` and `429` count as a working tunnel, everything else parks the entry for `cooldown_secs`. The sweep skips a cycle when direct egress is down too, so a dropped mobile route never throws the pool away. With `require_verified = true` only proven endpoints are leased, so a dead list can no longer turn every request into a `502`.
- **Direct fallback**: when no endpoint has passed a probe, requests go out directly instead of stalling behind dead proxies.
- **Dropped routes**: a connect failure says nothing about the model, so the same candidate is retried with backoff for `transport_retry_secs`; the error body carries the full transport chain (`no route to host`, certificate problem, proxy handshake) instead of a bare "error sending request".
- Model catalog refreshed in the background from each provider's `/models`, with the configured bootstrap models as fallback so routing works even when a listing is down. The listing fetch is retried, because one dropped route would otherwise leave the gateway with a nine-model bootstrap table instead of the real one.

## CI

`.github/workflows/ci.yml`:

- `check` — `cargo clippy --locked --all-targets --all-features -- -D warnings`, `cargo test --locked` (offline unit tests), locked release build, binary artifact. `Cargo.lock` is committed, so every runner resolves the exact same dependency tree.
- `smoke` — runs the release binary, checks health/readiness/models/metrics/admin auth/validation envelopes via curl.
- `e2e` — **live, no mocks**: `FREEFLOW_LIVE_TESTS=1 cargo test --locked --test live -- --ignored` starts the gateway in-process and makes real chat completions (plain, streaming and fallback) against the real free upstreams, including a request for a model id that does not exist so the gateway has to fall through to a live candidate, and a run with the real free proxy lists loaded where the gateway must still answer.
- `android` — cross-compiles the locked release build for `arm64-v8a` (NDK r26d, minSdk 21) and publishes the `freeflow-android-arm64` artifact, so the gateway can be built entirely in Actions and then run on an Android/Termux host.

Artifacts: `freeflow-linux-amd64` and `freeflow-android-arm64`.

## License

MIT
