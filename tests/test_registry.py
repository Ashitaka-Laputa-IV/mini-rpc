import asyncio
import json
import pytest
import fakeredis.aioredis

from mini_rpc.registry import RedisRegistry, ServiceInstance


@pytest.fixture
async def registry():
    fake_redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    reg = RedisRegistry(redis_url="redis://fake", heartbeat_interval=0.1, heartbeat_ttl=1.0, pull_interval=0.1)
    reg._redis = fake_redis
    yield reg
    await reg.close()
    await fake_redis.aclose()


class TestServiceInstance:
    def test_address(self):
        inst = ServiceInstance(service_name="TestService", host="127.0.0.1", port=9000)
        assert inst.address == "127.0.0.1:9000"

    def test_to_dict_from_dict_roundtrip(self):
        inst = ServiceInstance(
            service_name="TestService",
            host="127.0.0.1",
            port=9000,
            metadata={"version": "1.0"},
        )
        d = inst.to_dict()
        restored = ServiceInstance.from_dict(d)
        assert restored.service_name == inst.service_name
        assert restored.host == inst.host
        assert restored.port == inst.port
        assert restored.metadata == inst.metadata
        assert restored.address == inst.address


class TestRedisRegistry:
    @pytest.mark.asyncio
    async def test_register_and_discover(self, registry):
        inst = ServiceInstance(service_name="TestService", host="127.0.0.1", port=9000)
        await registry.register(inst)
        instances = await registry.discover("TestService")
        assert len(instances) == 1
        assert instances[0].address == "127.0.0.1:9000"

    @pytest.mark.asyncio
    async def test_deregister(self, registry):
        inst = ServiceInstance(service_name="TestService", host="127.0.0.1", port=9000)
        await registry.register(inst)
        await registry.deregister(inst)
        instances = await registry.discover("TestService")
        assert len(instances) == 0

    @pytest.mark.asyncio
    async def test_multiple_instances(self, registry):
        inst1 = ServiceInstance(service_name="TestService", host="127.0.0.1", port=9001)
        inst2 = ServiceInstance(service_name="TestService", host="127.0.0.1", port=9002)
        inst3 = ServiceInstance(service_name="TestService", host="127.0.0.1", port=9003)
        await registry.register(inst1)
        await registry.register(inst2)
        await registry.register(inst3)
        instances = await registry.discover("TestService")
        assert len(instances) == 3
        addresses = {i.address for i in instances}
        assert addresses == {"127.0.0.1:9001", "127.0.0.1:9002", "127.0.0.1:9003"}

    @pytest.mark.asyncio
    async def test_different_services(self, registry):
        inst_a = ServiceInstance(service_name="ServiceA", host="127.0.0.1", port=9001)
        inst_b = ServiceInstance(service_name="ServiceB", host="127.0.0.1", port=9002)
        await registry.register(inst_a)
        await registry.register(inst_b)
        instances_a = await registry.discover("ServiceA")
        instances_b = await registry.discover("ServiceB")
        assert len(instances_a) == 1
        assert len(instances_b) == 1

    @pytest.mark.asyncio
    async def test_discover_empty(self, registry):
        instances = await registry.discover("NonExistent")
        assert len(instances) == 0

    @pytest.mark.asyncio
    async def test_heartbeat_renews_registration(self, registry):
        inst = ServiceInstance(service_name="TestService", host="127.0.0.1", port=9000)
        await registry.register(inst)
        await registry.heartbeat()
        instances = await registry.discover("TestService")
        assert len(instances) == 1

    @pytest.mark.asyncio
    async def test_get_discovered(self, registry):
        inst = ServiceInstance(service_name="TestService", host="127.0.0.1", port=9000)
        await registry.register(inst)
        await registry.discover("TestService")
        cached = registry.get_discovered("TestService")
        assert len(cached) == 1

    @pytest.mark.asyncio
    async def test_get_discovered_empty(self, registry):
        cached = registry.get_discovered("NonExistent")
        assert len(cached) == 0

    @pytest.mark.asyncio
    async def test_subscribe_returns_queue(self, registry):
        q = registry.subscribe("TestService")
        assert isinstance(q, asyncio.Queue)

    @pytest.mark.asyncio
    async def test_register_same_address_overwrites(self, registry):
        inst1 = ServiceInstance(service_name="TestService", host="127.0.0.1", port=9000, metadata={"v": "1"})
        inst2 = ServiceInstance(service_name="TestService", host="127.0.0.1", port=9000, metadata={"v": "2"})
        await registry.register(inst1)
        await registry.register(inst2)
        instances = await registry.discover("TestService")
        assert len(instances) == 1
        assert instances[0].metadata["v"] == "2"
