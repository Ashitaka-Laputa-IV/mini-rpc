import asyncio
import pytest

from mini_rpc.client import ServiceProxy, RpcConsumer
from mini_rpc.loadbalancer import RoundRobinLoadBalancer, RandomLoadBalancer
from mini_rpc.network import RpcServer, RpcError
from mini_rpc.registry import RedisRegistry, ServiceInstance


class EchoService:
    def echo(self, message: str) -> str:
        return message

    def add(self, a: int, b: int) -> int:
        return a + b

    async def async_echo(self, message: str) -> str:
        await asyncio.sleep(0.01)
        return f"async:{message}"

    def slow_method(self) -> str:
        import time
        time.sleep(2)
        return "done"

    def error_method(self) -> None:
        raise RuntimeError("intentional error")


@pytest.fixture
async def registry_with_service():
    fake_redis = __import__("fakeredis.aioredis", fromlist=["FakeRedis"]).FakeRedis(decode_responses=True)
    reg = RedisRegistry(redis_url="redis://fake", heartbeat_interval=1.0, heartbeat_ttl=5.0, pull_interval=1.0)
    reg._redis = fake_redis

    server = RpcServer(host="127.0.0.1", port=0)
    server.register_service("EchoService", EchoService())
    await server.start()
    port = server._server.sockets[0].getsockname()[1]

    inst = ServiceInstance(service_name="EchoService", host="127.0.0.1", port=port)
    await reg.register(inst)
    await reg.discover("EchoService")

    yield reg, server, port

    await reg.close()
    await server.stop()
    await fake_redis.aclose()


class TestServiceProxy:
    @pytest.mark.asyncio
    async def test_proxy_call(self, registry_with_service):
        reg, server, port = registry_with_service
        proxy = ServiceProxy(
            service_name="EchoService",
            registry=reg,
            timeout=5.0,
        )
        result = await proxy.echo("hello")
        assert result == "hello"
        await proxy.close()

    @pytest.mark.asyncio
    async def test_proxy_add(self, registry_with_service):
        reg, server, port = registry_with_service
        proxy = ServiceProxy(service_name="EchoService", registry=reg)
        result = await proxy.add(3, 4)
        assert result == 7
        await proxy.close()

    @pytest.mark.asyncio
    async def test_proxy_async_method(self, registry_with_service):
        reg, server, port = registry_with_service
        proxy = ServiceProxy(service_name="EchoService", registry=reg)
        result = await proxy.async_echo("world")
        assert result == "async:world"
        await proxy.close()

    @pytest.mark.asyncio
    async def test_proxy_server_error(self, registry_with_service):
        reg, server, port = registry_with_service
        proxy = ServiceProxy(service_name="EchoService", registry=reg, retries=0)
        with pytest.raises(RpcError) as exc_info:
            await proxy.error_method()
        assert exc_info.value.code == 500
        await proxy.close()

    @pytest.mark.asyncio
    async def test_proxy_timeout(self, registry_with_service):
        reg, server, port = registry_with_service
        proxy = ServiceProxy(
            service_name="EchoService",
            registry=reg,
            timeout=0.5,
            retries=0,
        )
        with pytest.raises(asyncio.TimeoutError):
            await proxy.slow_method()
        await proxy.close()

    @pytest.mark.asyncio
    async def test_proxy_no_instances(self):
        fake_redis = __import__("fakeredis.aioredis", fromlist=["FakeRedis"]).FakeRedis(decode_responses=True)
        reg = RedisRegistry(redis_url="redis://fake")
        reg._redis = fake_redis
        proxy = ServiceProxy(service_name="NonExistent", registry=reg, retries=0)
        with pytest.raises(ConnectionError, match="No available instances"):
            await proxy.some_method()
        await reg.close()
        await fake_redis.aclose()

    @pytest.mark.asyncio
    async def test_proxy_private_attr_raises(self, registry_with_service):
        reg, server, port = registry_with_service
        proxy = ServiceProxy(service_name="EchoService", registry=reg)
        with pytest.raises(AttributeError):
            proxy._private
        await proxy.close()


class TestServiceProxyRetry:
    @pytest.mark.asyncio
    async def test_retry_on_connection_error(self):
        fake_redis = __import__("fakeredis.aioredis", fromlist=["FakeRedis"]).FakeRedis(decode_responses=True)
        reg = RedisRegistry(redis_url="redis://fake")
        reg._redis = fake_redis

        bad_inst = ServiceInstance(service_name="EchoService", host="127.0.0.1", port=19999)
        await reg.register(bad_inst)
        await reg.discover("EchoService")

        proxy = ServiceProxy(
            service_name="EchoService",
            registry=reg,
            retries=2,
            retry_delay=0.01,
            timeout=0.5,
        )
        with pytest.raises((ConnectionError, TimeoutError, asyncio.TimeoutError)):
            await proxy.echo("test")
        await proxy.close()
        await reg.close()
        await fake_redis.aclose()


class TestRpcConsumer:
    @pytest.mark.asyncio
    async def test_consumer_get_service(self, registry_with_service):
        reg, server, port = registry_with_service
        consumer = RpcConsumer(registry=reg, timeout=5.0)
        echo_service = consumer.get_service("EchoService")
        result = await echo_service.echo("consumer test")
        assert result == "consumer test"
        await consumer.close()

    @pytest.mark.asyncio
    async def test_consumer_caches_proxy(self, registry_with_service):
        reg, server, port = registry_with_service
        consumer = RpcConsumer(registry=reg)
        proxy1 = consumer.get_service("EchoService")
        proxy2 = consumer.get_service("EchoService")
        assert proxy1 is proxy2
        await consumer.close()

    @pytest.mark.asyncio
    async def test_consumer_with_load_balancer(self, registry_with_service):
        reg, server, port = registry_with_service
        consumer = RpcConsumer(
            registry=reg,
            load_balancer=RandomLoadBalancer(),
        )
        echo_service = consumer.get_service("EchoService")
        result = await echo_service.echo("lb test")
        assert result == "lb test"
        await consumer.close()
