import asyncio
import logging
import uuid
from typing import Any, Callable, Optional

from mini_rpc.protocol import ProtocolMessage, HEADER_SIZE
from mini_rpc.serializer import Serializer
from mini_rpc.proto import RpcRequest, RpcResponse

logger = logging.getLogger(__name__)


class ServiceRegistry:
    def __init__(self):
        self._services: dict[str, dict[str, Callable]] = {}

    def register(self, service_name: str, instance: Any) -> None:
        methods = {}
        for method_name in dir(instance):
            if method_name.startswith("_"):
                continue
            method = getattr(instance, method_name)
            if callable(method):
                methods[method_name] = method
        self._services[service_name] = methods
        logger.info("Registered service: %s with methods: %s", service_name, list(methods.keys()))

    def get_method(self, service_name: str, method_name: str) -> Optional[Callable]:
        methods = self._services.get(service_name)
        if methods is None:
            return None
        return methods.get(method_name)

    def get_services(self) -> dict[str, dict[str, Callable]]:
        return self._services.copy()


class RpcServer:
    def __init__(self, host: str = "0.0.0.0", port: int = 9000):
        self.host = host
        self.port = port
        self.registry = ServiceRegistry()
        self._server: Optional[asyncio.Server] = None

    def register_service(self, service_name: str, instance: Any) -> None:
        self.registry.register(service_name, instance)

    async def start(self) -> None:
        self._server = await asyncio.start_server(
            self._handle_connection, self.host, self.port
        )
        logger.info("RPC server started on %s:%d", self.host, self.port)

    async def serve_forever(self) -> None:
        if self._server is None:
            await self.start()
        async with self._server:
            await self._server.serve_forever()

    async def stop(self) -> None:
        if self._server:
            self._server.close()
            await self._server.wait_closed()
            logger.info("RPC server stopped")

    async def _handle_connection(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        addr = writer.get_extra_info("peername")
        logger.debug("New connection from %s", addr)
        try:
            while True:
                message = await self._read_message(reader)
                if message is None:
                    break
                response = await self._process_request(message)
                await self._write_message(writer, response)
        except asyncio.CancelledError:
            pass
        except Exception as e:
            logger.error("Connection error from %s: %s", addr, e)
        finally:
            writer.close()
            await writer.wait_closed()
            logger.debug("Connection closed from %s", addr)

    async def _read_message(self, reader: asyncio.StreamReader) -> Optional[bytes]:
        header_data = await reader.readexactly(HEADER_SIZE)
        import struct
        from mini_rpc.protocol import MAGIC, VERSION
        magic, version, length = struct.unpack("!IBI", header_data)
        if magic != MAGIC:
            raise ValueError(f"Invalid magic number: {magic:#010x}")
        if version != VERSION:
            raise ValueError(f"Unsupported version: {version}")
        if length == 0:
            return b""
        body = await reader.readexactly(length)
        return body

    async def _write_message(self, writer: asyncio.StreamWriter, data: bytes) -> None:
        msg = ProtocolMessage(version=1, body=data)
        writer.write(msg.encode())
        await writer.drain()

    async def _process_request(self, body: bytes) -> bytes:
        request = Serializer.decode_request(body)
        response = RpcResponse(request_id=request.request_id)
        try:
            method = self.registry.get_method(request.service_name, request.method_name)
            if method is None:
                response.code = 404
                response.message = (
                    f"Method not found: {request.service_name}.{request.method_name}"
                )
                return Serializer.encode_response(response)

            args = Serializer.deserialize_args(request.args)
            kwargs = Serializer.deserialize_kwargs(request.kwargs)

            result = method(*args, **kwargs)
            if asyncio.iscoroutine(result):
                result = await result

            response.code = 0
            response.message = "success"
            response.data = Serializer.serialize_result(result)
        except Exception as e:
            response.code = 500
            response.message = f"{type(e).__name__}: {e}"
            logger.error("Error processing request %s: %s", request.request_id, e)
        return Serializer.encode_response(response)


class RpcClient:
    def __init__(self, host: str = "127.0.0.1", port: int = 9000):
        self.host = host
        self.port = port
        self._reader: Optional[asyncio.StreamReader] = None
        self._writer: Optional[asyncio.StreamWriter] = None
        self._lock = asyncio.Lock()

    async def connect(self) -> None:
        self._reader, self._writer = await asyncio.open_connection(self.host, self.port)
        logger.info("Connected to RPC server %s:%d", self.host, self.port)

    async def close(self) -> None:
        if self._writer:
            self._writer.close()
            await self._writer.wait_closed()
            self._reader = None
            self._writer = None
            logger.info("Disconnected from RPC server")

    async def call(
        self,
        service_name: str,
        method_name: str,
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        if self._writer is None:
            raise ConnectionError("Not connected to server")

        request_id = uuid.uuid4().hex
        request = RpcRequest(
            request_id=request_id,
            service_name=service_name,
            method_name=method_name,
            args=Serializer.serialize_args(*args),
            kwargs=Serializer.serialize_kwargs(**kwargs),
        )

        async with self._lock:
            body = Serializer.encode_request(request)
            msg = ProtocolMessage(version=1, body=body)
            self._writer.write(msg.encode())
            await self._writer.drain()

            response_body = await self._read_response()
            response = Serializer.decode_response(response_body)

        if response.code != 0:
            raise RpcError(response.code, response.message)

        return Serializer.deserialize_result(response.data)

    async def _read_response(self) -> bytes:
        header_data = await self._reader.readexactly(HEADER_SIZE)
        import struct
        from mini_rpc.protocol import MAGIC, VERSION
        magic, version, length = struct.unpack("!IBI", header_data)
        if magic != MAGIC:
            raise ValueError(f"Invalid magic number: {magic:#010x}")
        if version != VERSION:
            raise ValueError(f"Unsupported version: {version}")
        if length == 0:
            return b""
        return await self._reader.readexactly(length)


class RpcError(Exception):
    def __init__(self, code: int, message: str):
        self.code = code
        self.message = message
        super().__init__(f"RPC error {code}: {message}")
