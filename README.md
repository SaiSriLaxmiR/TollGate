# Tollgate

A reliability- and security-focused gateway for [Model Context Protocol](https://modelcontextprotocol.io) (MCP) tool servers.

AI agents call tools (refund an order, query a database, send an email) through MCP servers. Tollgate sits between agents and those servers: agents connect to one endpoint, and Tollgate routes each call to the right server. The goal is to stop the failures that hurt most once tools have side effects: an outage when one server goes down, a refund that runs twice because the agent retried, a tool whose description was quietly changed to inject instructions.

New to the idea? [How Tollgate works](docs/how-tollgate-works.md) walks through one request and a double-refund example. [MCP gateway comparison](docs/mcp-gateway-comparison.md) covers the existing gateways and the gaps Tollgate targets.

> **Status: Milestones 1–5 done**, including measured [benchmarks](docs/benchmarks.md). See [Roadmap](#roadmap).

## What works today

- **One endpoint, many servers.** `POST /mcp` accepts MCP JSON-RPC requests. `tools/list` merges the tools of every configured server; `tools/call` routes to the right one.
- **Namespaced tools.** Tools appear as `<upstream>__<tool>`, for example `payments__refund_order`, so two servers can both have a tool called `search`.
- **Failure isolation.** If one server is down, `tools/list` still returns the other servers' tools and names the missing server in `_meta["tollgate/unavailableUpstreams"]`. A call to a down server returns JSON-RPC error `-32001` (upstream unavailable) instead of hanging.
- **Stateless MCP.** Targets MCP revision 2026-07-28, which has no sessions, so any number of gateway instances can run behind a plain load balancer. `initialize` is still answered for clients on older revisions.
- **Streamable HTTP upstreams.** Reads both plain JSON and Server-Sent Events responses from upstream servers.
- **Authentication.** Every `/mcp` request needs a JWT (`Authorization: Bearer ...`), signed with HS256 and checked for signature, expiry, issuer and audience. The token's `sub` claim is the agent id. Missing or invalid tokens get HTTP 401 before the request body is even read.
- **Per-agent tool policy.** Each agent has an allow list of tool name patterns (`orders__*`). `tools/list` only shows an agent the tools it may use, and a call to any other tool gets the same "Unknown tool" error as a tool that doesn't exist, so agents can't probe for hidden tools. Agents not in the config can use nothing.
- **Rate limiting.** An optional token bucket per agent (`per_minute`, `burst`) on `tools/call`. Over the limit, the gateway returns HTTP 429 with a `Retry-After` header, and the call never reaches the tool server. Buckets live in Redis and are updated by one Lua script, so the limit holds across every gateway instance and two instances can't both take the last token.
- **Tool-definition pinning.** Each tool's definition (description, schemas and annotations) is hashed and pinned in Postgres the first time Tollgate sees it. If a server later changes a tool, the gateway hides the tool from `tools/list`, refuses calls to it (-32008), and logs an alert, until an admin reviews and approves the change. This stops tool poisoning and "rug pulls". Annotations are pinned too: otherwise a server could flip `readOnlyHint` on a refund tool and make the gateway fail over (re-run) timed-out refunds. A call is only forwarded for a tool the gateway has listed and checked; on its first call to a server, the gateway lists that server first.
- **Audit log.** Every `/mcp` request becomes one row in Postgres: time, request ID, agent, tool, arguments, idempotency key, outcome, error code, upstream, the replica that served it, and latency. Outcomes record the real reason, e.g. `denied` for a policy refusal even though the agent was told "Unknown tool", and `replayed` for an idempotent retry. Each response carries the request ID in an `X-Request-Id` header. Rows are queued in memory and written in batches by a background task, so the database is never on a tool call's path. If Postgres is down, audit rows are dropped and counted, and tool calls keep working.
- **Tracing.** With an OTLP endpoint configured, every request is traced with OpenTelemetry. The trace shows the gateway's steps (rate limit, pin check, idempotency claim), each replica attempt (with breaker state, and whether the tool may have run), skipped replicas, and the Redis commands and HTTP calls underneath. An agent's `traceparent` is continued, and Tollgate forwards it to the tool server, so one trace covers agent → gateway → tool. The request ID, agent, tool and outcome are on the request's span, matching its audit row. Off by default.
- **Idempotency keys.** Send `Idempotency-Key: <key>` with a `tools/call`, and a retry with the same key gets the saved response instead of running the tool again, even through a different gateway instance. The key is claimed with Redis `SET NX`, so two requests racing with one key can't both run it. If the call may have run but the outcome is unknown (a timeout), that error is saved too, so a retry can't run it a second time. If the call certainly never arrived, the key is released and a retry can run it. Reusing a key for different arguments is refused. Keys are scoped per agent and kept for 24 hours.
- **Replicas and circuit breakers.** Each upstream can list several replica URLs, tried in order. Each replica has its own circuit breaker: after a number of failures in a row it opens, and calls skip that replica until a trial call after the reset timeout succeeds. Each replica also has its own connection pool, so calls stuck connecting to a dead replica can't use up the connections the healthy one needs, and a separate, shorter connect timeout (`connect_timeout_s`) detects a dead replica sooner than the call timeout would.
- **Failover that won't run a side effect twice.** If the connection is refused, the request never arrived, so the call moves to the next replica. After a timeout or a 5xx the tool may already have run, so only read-only or idempotent tools move on. Calls to other tools return "outcome unknown" (-32004) instead of risking a double refund. Tollgate reads `readOnlyHint` and `idempotentHint` from each server's tool definitions, and the config can override them. See [When failover is safe](docs/how-tollgate-works.md#when-failover-is-safe).
- **Mock servers.** `orders` and `payments` mock MCP servers with deterministic state. The payments mock records every refund it executes, so duplicate side effects can be counted exactly. `POST /_faults` switches a mock between `ok`, `fail` (HTTP 503) and `slow` (does the work, then answers late), for testing failover.

## Performance

Measured on one laptop (i7-11370H, Windows 11, everything on the same machine); full method and caveats in [docs/benchmarks.md](docs/benchmarks.md).

- **Overhead per call:** +3.5 ms at p50 and +6.3 ms at p99 over calling the tool server directly; +7.3 ms / +13.2 ms with a rate limit and an idempotency key (3 Redis round trips).
- **Throughput:** 328 req/s at 64 concurrent requests from one gateway process. Spreading upstream calls over 16 HTTP clients instead of one shared client raised this from 141 req/s and cut p99 from 1.8 s to 0.35 s.
- **Failover:** with the primary replica killed under 100 req/s of read-only calls, no request failed. A 0.25 s connect timeout brought recovery from about 2.1 s to 0.28 s and the worst request from 2.9 s to under 0.4 s.

## Quickstart

Requires Python 3.11 or later.

```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -e ".[dev]"
cp config/gateway.example.yaml config/gateway.yaml
docker compose up -d redis postgres
export TOLLGATE_JWT_SECRET=$(python -c "import secrets; print(secrets.token_urlsafe(48))")
```

Start the two mock servers and the gateway, each in its own terminal:

```bash
python -m mock_servers orders --port 9001
python -m mock_servers payments --port 9002
python -m tollgate --config config/gateway.yaml --port 8080
```

## Tests

```bash
pytest
```

## Layout

```
src/tollgate/
  app.py        FastAPI app and the /mcp endpoint
  auth.py       JWT verification
  policy.py     per-agent tool allow lists
  ratelimit.py  per-agent token buckets
  tokens.py     makes test tokens
  registry.py   merges tools from all upstreams
  upstream.py   JSON-RPC client: replicas, failover, JSON and SSE
  breaker.py    circuit breaker for one replica
  idempotency.py  idempotency keys in Redis
  pins.py       tool-definition pinning, and admin commands
  audit.py      audit events and batching writer
  db.py         Postgres: schema, pin store, audit sink
  tracing.py    OpenTelemetry setup and attribute names
  jsonrpc.py    JSON-RPC 2.0 helpers and error codes
  config.py     YAML config, validated with pydantic
mock_servers/   deterministic mock MCP servers
bench/          load generator and benchmark runner
config/         example gateway config
tests/          pytest suite
docs/           design notes
```

## Stack

Python 3.11, FastAPI, httpx (async), pydantic, PyYAML, PyJWT, Redis, Postgres with asyncpg, OpenTelemetry, Docker Compose, pytest, fakeredis.
