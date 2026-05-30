import asyncio
import logging
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Optional

from mini_rpc.loadbalancer import LoadBalancer, RoundRobinLoadBalancer
from mini_rpc.network import RpcClient, RpcError
from mini_rpc.registry import RedisRegistry, ServiceInstance

logger = logging.getLogger(__name__)


class ServiceProxy:
    def __init__(
        self,
        service_name: str,
        registry: RedisRegistry,
        load_balancer: Optional[LoadBalancer] = None,
        timeout: float = 5.0,
        retries: int = 0,
        retry_delay: float = 0.1,
    ):
        self._service_name = service_name
        self._registry = registry
        self._load_balancer = load_balancer or RoundRobinLoadBalancer()
        self._timeout = timeout
        self._retries = retries
        self._retry_delay = retry_delay
        self._clients: dict[str, RpcClient] = {}

    def __getattr__(self, method_name: str):
        if method_name.startswith("_"):
            raise AttributeError(method_name)

        async def method_call(*args, **kwargs):
            return await self._invoke(method_name, *args, **kwargs)

        return method_call

    async def _invoke(self, method_name: str, *args, **kwargs) -> Any:
        last_error = None
        attempts = self._retries + 1
        for attempt in range(attempts):
            try:
                return await asyncio.wait_for(
                    self._do_invoke(method_name, *args, **kwargs),
                    timeout=self._timeout,
                )
            except (RpcError, ConnectionError, TimeoutError, asyncio.TimeoutError, OSError) as e:
                last_error = e
                logger.warning(
                    "Attempt %d/%d failed for %s.%s: %s",
                    attempt + 1,
                    attempts,
                    self._service_name,
                    method_name,
                    e,
                )
                if attempt < self._retries:
                    await asyncio.sleep(self._retry_delay)
        raise last_error

    async def _do_invoke(self, method_name: str, *args, **kwargs) -> Any:
        instances = self._registry.get_discovered(self._service_name)
        if not instances:
            instances = await self._registry.discover(self._service_name)
        if not instances:
            raise ConnectionError(f"No available instances for service: {self._service_name}")

        instance = self._load_balancer.select(instances, key=f"{method_name}")
        client = await self._get_client(instance)
        return await client.call(self._service_name, method_name, *args, **kwargs)

    async def _get_client(self, instance: ServiceInstance) -> RpcClient:
        client = self._clients.get(instance.address)
        if client is None or client._writer is None:
            client = RpcClient(host=instance.host, port=instance.port)
            await client.connect()
            self._clients[instance.address] = client
        return client

    async def close(self) -> None:
        for client in self._clients.values():
            try:
                await client.close()
            except Exception as e:
                logger.error("Error closing client: %s", e)
        self._clients.clear()


class RpcConsumer:
    def __init__(
        self,
        registry: RedisRegistry,
        load_balancer: Optional[LoadBalancer] = None,
        timeout: float = 5.0,
        retries: int = 0,
        retry_delay: float = 0.1,
        executor: Optional[ThreadPoolExecutor] = None,
    ):
        self._registry = registry
        self._load_balancer = load_balancer
        self._timeout = timeout
        self._retries = retries
        self._retry_delay = retry_delay
        self._executor = executor or ThreadPoolExecutor(max_workers=4)
        self._proxies: dict[str, ServiceProxy] = {}

    def get_service(self, service_name: str) -> ServiceProxy:
        if service_name not in self._proxies:
            self._proxies[service_name] = ServiceProxy(
                service_name=service_name,
                registry=self._registry,
                load_balancer=self._load_balancer,
                timeout=self._timeout,
                retries=self._retries,
                retry_delay=self._retry_delay,
            )
        return self._proxies[service_name]

    async def close(self) -> None:
        for proxy in self._proxies.values():
            await proxy.close()
        self._executor.shutdown(wait=False)
