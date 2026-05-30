import asyncio
import pytest
import fakeredis.aioredis

from mini_rpc.client import RpcConsumer
from mini_rpc.loadbalancer import RoundRobinLoadBalancer, RandomLoadBalancer, ConsistentHashLoadBalancer
from mini_rpc.network import RpcServer
from mini_rpc.registry import RedisRegistry, ServiceInstance
from mini_rpc.server import RpcProvider


class UserService:
    def get_name(self, user_id: int) -> str:
        return f"user_{user_id}"

    def greet(self, name: str) -> str:
        return f"Hello, {name}!"


class OrderService:
    def create_order(self, item: str, quantity: int) -> dict:
        return {"item": item, "quantity": quantity, "status": "created"}

    def get_order(self, order_id: int) -> dict:
        return {"order_id": order_id, "status": "shipped"}


@pytest.fixture
async def full_setup():
    fake_redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    registry = RedisRegistry(
        redis_url="redis://fake",
        heartbeat_interval=1.0,
        heartbeat_ttl=5.0,
        pull_interval=1.0,
    )
    registry._redis = fake_redis

    user_server1 = RpcServer(host="127.0.0.1", port=0)
    user_server1.register_service("UserService", UserService())
    await user_server1.start()
    port1 = user_server1._server.sockets[0].getsockname()[1]

    user_server2 = RpcServer(host="127.0.0.1", port=0)
    user_server2.register_service("UserService", UserService())
    await user_server2.start()
    port2 = user_server2._server.sockets[0].getsockname()[1]

    order_server = RpcServer(host="127.0.0.1", port=0)
    order_server.register_service("OrderService", OrderService())
    await order_server.start()
    port3 = order_server._server.sockets[0].getsockname()[1]

    await registry.register(ServiceInstance(service_name="UserService", host="127.0.0.1", port=port1))
    await registry.register(ServiceInstance(service_name="UserService", host="127.0.0.1", port=port2))
    await registry.register(ServiceInstance(service_name="OrderService", host="127.0.0.1", port=port3))

    await registry.discover("UserService")
    await registry.discover("OrderService")

    yield registry, (user_server1, user_server2, order_server), (port1, port2, port3)

    await registry.close()
    for s in [user_server1, user_server2, order_server]:
        await s.stop()
    await fake_redis.aclose()


class TestEndToEnd:
    @pytest.mark.asyncio
    async def test_basic_rpc_call(self, full_setup):
        registry, servers, ports = full_setup
        consumer = RpcConsumer(registry=registry, timeout=5.0)
        user_service = consumer.get_service("UserService")
        result = await user_service.get_name(42)
        assert result == "user_42"
        await consumer.close()

    @pytest.mark.asyncio
    async def test_multiple_services(self, full_setup):
        registry, servers, ports = full_setup
        consumer = RpcConsumer(registry=registry, timeout=5.0)
        user_service = consumer.get_service("UserService")
        order_service = consumer.get_service("OrderService")

        name = await user_service.get_name(1)
        assert name == "user_1"

        order = await order_service.create_order("widget", 3)
        assert order == {"item": "widget", "quantity": 3, "status": "created"}

        await consumer.close()

    @pytest.mark.asyncio
    async def test_load_balancing_round_robin(self, full_setup):
        registry, servers, ports = full_setup
        consumer = RpcConsumer(
            registry=registry,
            load_balancer=RoundRobinLoadBalancer(),
            timeout=5.0,
        )
        user_service = consumer.get_service("UserService")
        for i in range(4):
            result = await user_service.get_name(i)
            assert result == f"user_{i}"
        await consumer.close()

    @pytest.mark.asyncio
    async def test_load_balancing_random(self, full_setup):
        registry, servers, ports = full_setup
        consumer = RpcConsumer(
            registry=registry,
            load_balancer=RandomLoadBalancer(),
            timeout=5.0,
        )
        user_service = consumer.get_service("UserService")
        for i in range(10):
            result = await user_service.get_name(i)
            assert result == f"user_{i}"
        await consumer.close()

    @pytest.mark.asyncio
    async def test_load_balancing_consistent_hash(self, full_setup):
        registry, servers, ports = full_setup
        consumer = RpcConsumer(
            registry=registry,
            load_balancer=ConsistentHashLoadBalancer(),
            timeout=5.0,
        )
        user_service = consumer.get_service("UserService")
        result1 = await user_service.get_name(1)
        result2 = await user_service.get_name(1)
        assert result1 == result2
        await consumer.close()

    @pytest.mark.asyncio
    async def test_concurrent_calls(self, full_setup):
        registry, servers, ports = full_setup
        consumer = RpcConsumer(registry=registry, timeout=5.0)
        user_service = consumer.get_service("UserService")

        tasks = [user_service.get_name(i) for i in range(20)]
        results = await asyncio.gather(*tasks)
        for i, result in enumerate(results):
            assert result == f"user_{i}"
        await consumer.close()


class TestRpcProvider:
    @pytest.mark.asyncio
    async def test_provider_start_and_register(self):
        fake_redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
        registry = RedisRegistry(redis_url="redis://fake")
        registry._redis = fake_redis

        provider = RpcProvider(
            service_name="TestService",
            host="127.0.0.1",
            port=0,
            registry=registry,
        )
        provider.register_service(UserService())
        await provider.start()

        instances = await registry.discover("TestService")
        assert len(instances) == 1

        await provider.stop()
        await registry.close()
        await fake_redis.aclose()

    @pytest.mark.asyncio
    async def test_provider_deregister_on_stop(self):
        fake_redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
        registry = RedisRegistry(redis_url="redis://fake")
        registry._redis = fake_redis

        provider = RpcProvider(
            service_name="TestService",
            host="127.0.0.1",
            port=0,
            registry=registry,
        )
        provider.register_service(UserService())
        await provider.start()
        await provider.stop()

        instances = await registry.discover("TestService")
        assert len(instances) == 0

        await registry.close()
        await fake_redis.aclose()
