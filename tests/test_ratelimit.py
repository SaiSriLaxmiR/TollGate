"""Rate limiting, with the token bucket in (fake) Redis."""
from __future__ import annotations
import asyncio, httpx, pytest
from tollgate.app import create_app
from tollgate.config import RateLimitConfig
from tollgate.jsonrpc import RATE_LIMITED
from tollgate.ratelimit import RateLimited, RateLimiter
from .conftest import SECRET, RoutingTransport, make_config, post_rpc
from .fakes import FakeAuditSink, FakePinStore
LOOKUP = {"name": "orders__lookup_order", "arguments": {"order_id": 9281}}

async def test_bucket_allows_burst_then_reports_wait(redis):
    limiter = RateLimiter(redis, {"bot": RateLimitConfig(per_minute=60, burst=2)})
    await limiter.check("bot"); await limiter.check("bot")
    with pytest.raises(RateLimited) as exc: await limiter.check("bot")
    assert exc.value.retry_after_s == 1

async def test_bucket_refills_but_never_above_burst(redis):
    limiter = RateLimiter(redis, {"bot": RateLimitConfig(per_minute=1200, burst=2)})
    await limiter.check("bot"); await asyncio.sleep(0.3); await limiter.check("bot"); await limiter.check("bot")
    with pytest.raises(RateLimited): await limiter.check("bot")

async def test_bucket_expires_when_idle(redis):
    limiter = RateLimiter(redis, {"bot": RateLimitConfig(per_minute=60, burst=2)})
    await limiter.check("bot"); ttl = await redis.ttl("tollgate:ratelimit:bot")
    assert 0 < ttl <= 3

async def test_over_limit_gets_429_with_retry_after(gateway_client):
    for _ in range(2): assert (await post_rpc(gateway_client, "tools/call", LOOKUP, agent="limited-bot")).status_code == 200
    resp = await post_rpc(gateway_client, "tools/call", LOOKUP, agent="limited-bot")
    assert resp.status_code == 429 and resp.headers["Retry-After"] == "1" and resp.json()["error"]["code"] == RATE_LIMITED
    await asyncio.sleep(0.15)
    assert (await post_rpc(gateway_client, "tools/call", LOOKUP, agent="limited-bot")).status_code == 200

async def test_rate_limited_call_never_reaches_upstream(gateway_client, mocks):
    refund = {"name": "payments__refund_order", "arguments": {"order_id": 9281, "amount": 5}}
    statuses = [(await post_rpc(gateway_client, "tools/call", refund, agent="limited-bot")).status_code for _ in range(3)]
    assert statuses == [200, 200, 429]
    assert len(mocks["payments"].state["refunds"]) == 2

async def test_one_agents_limit_does_not_affect_another(gateway_client):
    for _ in range(3): await post_rpc(gateway_client, "tools/call", LOOKUP, agent="limited-bot")
    assert (await post_rpc(gateway_client, "tools/call", LOOKUP, agent="tester")).status_code == 200

async def test_tools_list_is_not_rate_limited(gateway_client):
    for _ in range(5): assert (await post_rpc(gateway_client, "tools/list", agent="limited-bot")).status_code == 200

async def test_limit_is_shared_across_gateway_instances(redis, upstream_apps, clock):
    upstream_http = httpx.AsyncClient(transport=RoutingTransport(upstream_apps))
    gateways = [httpx.AsyncClient(transport=httpx.ASGITransport(app=create_app(make_config(), SECRET, client=upstream_http, clock=clock, redis=redis, pin_store=FakePinStore(), audit_sink=FakeAuditSink())), base_url="http://tollgate") for _ in range(2)]
    statuses = [(await post_rpc(gateways[i % 2], "tools/call", LOOKUP, agent="limited-bot")).status_code for i in range(3)]
    assert statuses == [200, 200, 429]
    for g in gateways: await g.aclose()
    await upstream_http.aclose()
