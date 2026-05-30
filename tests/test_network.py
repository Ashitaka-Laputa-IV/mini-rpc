import asyncio
import pytest
from mini_rpc.network import RpcServer, RpcClient, RpcError, ServiceRegistry


class CalculatorService:
    def add(self, a: int, b: int) -> int:
        return a + b

    def multiply(self, a: int, b: int) -> int:
        return a * b

    def divide(self, a: int, b: int) -> float:
        if b == 0:
            raise ValueError("Division by zero")
        return a / b


class GreetingService:
    async def say_hello(self, name: str) -> str:
        await asyncio.sleep(0.01)
        return f"Hello, {name}!"

    def goodbye(self, name: str) -> str:
        return f"Goodbye, {name}!"


@pytest.fixture
async def server_and_client():
    server = RpcServer(host="127.0.0.1", port=0)
    server.register_service("CalculatorService", CalculatorService())
    server.register_service("GreetingService", GreetingService())
    await server.start()
    port = server._server.sockets[0].getsockname()[1]

    client = RpcClient(host="127.0.0.1", port=port)
    await client.connect()

    yield server, client

    await client.close()
    await server.stop()


class TestServiceRegistry:
    def test_register_service(self):
        registry = ServiceRegistry()
        registry.register("CalculatorService", CalculatorService())
        method = registry.get_method("CalculatorService", "add")
        assert method is not None
        assert method(2, 3) == 5

    def test_get_nonexistent_service(self):
        registry = ServiceRegistry()
        assert registry.get_method("NonExistent", "method") is None

    def test_get_nonexistent_method(self):
        registry = ServiceRegistry()
        registry.register("CalculatorService", CalculatorService())
        assert registry.get_method("CalculatorService", "nonexistent") is None

    def test_private_methods_excluded(self):
        registry = ServiceRegistry()
        registry.register("CalculatorService", CalculatorService())
        assert registry.get_method("CalculatorService", "__init__") is None


class TestRpcServerClient:
    @pytest.mark.asyncio
    async def test_sync_call(self, server_and_client):
        server, client = server_and_client
        result = await client.call("CalculatorService", "add", 2, 3)
        assert result == 5

    @pytest.mark.asyncio
    async def test_sync_call_multiply(self, server_and_client):
        server, client = server_and_client
        result = await client.call("CalculatorService", "multiply", 4, 5)
        assert result == 20

    @pytest.mark.asyncio
    async def test_async_call(self, server_and_client):
        server, client = server_and_client
        result = await client.call("GreetingService", "say_hello", "World")
        assert result == "Hello, World!"

    @pytest.mark.asyncio
    async def test_call_with_kwargs(self, server_and_client):
        server, client = server_and_client
        result = await client.call("CalculatorService", "add", a=10, b=20)
        assert result == 30

    @pytest.mark.asyncio
    async def test_method_not_found(self, server_and_client):
        server, client = server_and_client
        with pytest.raises(RpcError) as exc_info:
            await client.call("CalculatorService", "nonexistent")
        assert exc_info.value.code == 404

    @pytest.mark.asyncio
    async def test_server_side_error(self, server_and_client):
        server, client = server_and_client
        with pytest.raises(RpcError) as exc_info:
            await client.call("CalculatorService", "divide", 1, 0)
        assert exc_info.value.code == 500
        assert "Division by zero" in exc_info.value.message

    @pytest.mark.asyncio
    async def test_multiple_calls(self, server_and_client):
        server, client = server_and_client
        for i in range(10):
            result = await client.call("CalculatorService", "add", i, i)
            assert result == i * 2

    @pytest.mark.asyncio
    async def test_call_without_connect(self):
        client = RpcClient(host="127.0.0.1", port=9999)
        with pytest.raises(ConnectionError):
            await client.call("Service", "method")

    @pytest.mark.asyncio
    async def test_goodbye(self, server_and_client):
        server, client = server_and_client
        result = await client.call("GreetingService", "goodbye", "World")
        assert result == "Goodbye, World!"
