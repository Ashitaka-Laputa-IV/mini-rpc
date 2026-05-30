import asyncio
import logging
from typing import Any, Optional

from mini_rpc.network import RpcServer, ServiceRegistry
from mini_rpc.registry import RedisRegistry, ServiceInstance

logger = logging.getLogger(__name__)


class RpcProvider:
    def __init__(
        self,
        service_name: str,
        host: str = "0.0.0.0",
        port: int = 9000,
        registry: Optional[RedisRegistry] = None,
    ):
        self._service_name = service_name
        self._host = host
        self._port = port
        self._registry = registry
        self._server = RpcServer(host=host, port=port)
        self._instance: Optional[ServiceInstance] = None

    def register_service(self, instance: Any) -> None:
        self._server.register_service(self._service_name, instance)

    async def start(self) -> None:
        await self._server.start()
        actual_port = self._server._server.sockets[0].getsockname()[1]
        self._port = actual_port

        if self._registry:
            self._instance = ServiceInstance(
                service_name=self._service_name,
                host=self._host if self._host != "0.0.0.0" else "127.0.0.1",
                port=actual_port,
            )
            await self._registry.register(self._instance)
            await self._registry.start_heartbeat()
            logger.info("Service %s registered at %s:%d", self._service_name, self._instance.host, actual_port)

    async def serve_forever(self) -> None:
        await self._server.serve_forever()

    async def stop(self) -> None:
        if self._registry and self._instance:
            await self._registry.deregister(self._instance)
        await self._server.stop()
