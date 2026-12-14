"""Audit log tests."""
from __future__ import annotations
import logging, uuid, httpx, pytest
from mock_servers.server import create_mock_app, orders_server, payments_server
from tollgate.app import create_app
from tollgate.audit import AuditEvent, AuditLog
from tollgate.jsonrpc import TOOL_BLOCKED
from .conftest import SECRET, FakeClock, RoutingTransport, make_config, post_rpc, rpc
from .fakes import FakeAuditSink, FakePinStore
REFUND={"name":"payments__refund_order","arguments":{"order_id":9281,"amount":49.99}}
LOOKUP={"name":"orders__lookup_order","arguments":{"order_id":9281}}
class BatchRecordingSink(FakeAuditSink):
    def __init__(self):super().__init__();self.batches=[]
    async def write(self,events):await super().write(events);self.batches.append(len(events))
async def test_events_are_written_in_batches():
    sink=BatchRecordingSink();log=AuditLog(sink,batch_size=3,flush_interval_s=0.05)
    for _ in range(7):log.record(AuditEvent(outcome="ok"))
    await log.flush();assert sink.batches==[3,3,1];await log.stop()
async def test_stop_writes_what_is_queued():
    sink=FakeAuditSink();log=AuditLog(sink,flush_interval_s=10)
    for _ in range(5):log.record(AuditEvent(outcome="ok"))
    await log.stop();assert len(sink.events)==5
async def test_full_queue_drops_and_counts():
    sink=FakeAuditSink();log=AuditLog(sink,max_queue=2)
    for _ in range(5):log.record(AuditEvent(outcome="ok"))
    assert log.dropped==3;await log.stop();assert len(sink.events)==2
async def test_database_failure_drops_batch_logs_once_and_writer_survives(caplog):
    sink=FakeAuditSink();sink.down=True;log=AuditLog(sink,flush_interval_s=0.01)
    with caplog.at_level(logging.ERROR,logger="tollgate.audit"):
        for _ in range(3):log.record(AuditEvent(outcome="ok"));await log.flush()
    assert log.dropped==3;assert len([r for r in caplog.records if "dropped" in r.message])==1
    sink.down=False;log.record(AuditEvent(outcome="ok"));await log.flush();assert len(sink.events)==1;await log.stop()
@pytest.fixture
def payments():return payments_server()
@pytest.fixture
def transport(payments):return RoutingTransport({"orders":create_mock_app(orders_server()),"payments":create_mock_app(payments),"payments-b":create_mock_app(payments_server())})
@pytest.fixture
def sink():return FakeAuditSink()
@pytest.fixture
async def gw(transport,redis,sink):
    config=make_config(upstreams=[{"name":"orders","urls":["http://orders/mcp"]},{"name":"payments","urls":["http://payments/mcp","http://payments-b/mcp"],"timeout_s":0.2}])
    app=create_app(config,SECRET,client=httpx.AsyncClient(transport=transport),clock=FakeClock(),redis=redis,pin_store=FakePinStore(),audit_sink=sink)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url="http://tollgate") as client:
        client.audit=app.state.gateway.audit;yield client
async def events(gw,sink):await gw.audit.flush();return sink.events
async def test_successful_call_is_recorded_with_its_details(gw,sink):
    resp=await post_rpc(gw,"tools/call",REFUND,idem_key="k1");[event]=await events(gw,sink)
    assert str(event.request_id)==resp.headers["X-Request-Id"];assert(event.agent,event.method,event.tool,event.outcome)==("tester","tools/call",REFUND["name"],"ok")
    assert event.arguments=={"order_id":9281,"amount":49.99};assert(event.upstream,event.replica,event.idempotency_key)==("payments",0,"k1");assert event.latency_ms>0
async def test_every_request_gets_a_unique_request_id(gw,sink):
    ids={(await post_rpc(gw,"tools/list")).headers["X-Request-Id"] for _ in range(3)};assert len(ids)==3;assert all(uuid.UUID(i) for i in ids)
async def test_failover_records_the_replica_that_served(gw,sink,transport):
    transport.down.add("payments");await rpc(gw,"tools/call",REFUND);[event]=await events(gw,sink);assert(event.outcome,event.replica)==("ok",1)
async def test_policy_denial_is_recorded_as_denied(gw,sink):
    resp=await rpc(gw,"tools/call",REFUND,agent="readonly-bot");assert resp["error"]["message"].startswith("Unknown tool");[event]=await events(gw,sink);assert event.outcome=="denied"
async def test_unauthenticated_request_is_recorded(gw,sink):
    resp=await gw.post("/mcp",json={"jsonrpc":"2.0","id":1,"method":"tools/list"});assert resp.status_code==401 and "X-Request-Id" in resp.headers
    [event]=await events(gw,sink);assert(event.agent,event.outcome)==(None,"unauthenticated")
async def test_audit_outage_does_not_affect_tool_calls(gw,sink):
    sink.down=True;resp=await rpc(gw,"tools/call",LOOKUP);assert resp["result"]["isError"] is False;await gw.audit.flush();assert gw.audit.dropped==1
