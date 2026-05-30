import asyncio
import json
import logging
import time
from dataclasses import dataclass, field
from typing import Optional

import redis.asyncio as aioredis

logger = logging.getLogger(__name__)

SERVICE_KEY_PREFIX = "mini_rpc:services:"
CHANNEL_PREFIX = "mini_rpc:channel:"


@dataclass
class ServiceInstance:
    service_name: str
    host: str
    port: int
    metadata: dict = field(default_factory=dict)

    @property
    def address(self) -> str:
        return f"{self.host}:{self.port}"

    def to_dict(self) -> dict:
        return {
            "service_name": self.service_name,
            "host": self.host,
            "port": self.port,
            "metadata": self.metadata,
        }

    @classmethod
    def from_dict(cls, data: dict) -> "ServiceInstance":
        return cls(
            service_name=data["service_name"],
            host=data["host"],
            port=data["port"],
            metadata=data.get("metadata", {}),
        )


class RedisRegistry:
    def __init__(
        self,
        redis_url: str = "redis://localhost:6379",
        heartbeat_interval: float = 5.0,
        heartbeat_ttl: float = 15.0,
        pull_interval: float = 10.0,
    ):
        self._redis_url = redis_url
        self._redis: Optional[aioredis.Redis] = None
        self._heartbeat_interval = heartbeat_interval
        self._heartbeat_ttl = heartbeat_ttl
        self._pull_interval = pull_interval
        self._registered_instances: dict[str, ServiceInstance] = {}
        self._discovered_services: dict[str, list[ServiceInstance]] = {}
        self._subscribers: dict[str, list[asyncio.Queue]] = {}
        self._heartbeat_task: Optional[asyncio.Task] = None
        self._pull_task: Optional[asyncio.Task] = None
        self._subscribe_task: Optional[asyncio.Task] = None

    async def _get_redis(self) -> aioredis.Redis:
        if self._redis is None:
            self._redis = aioredis.from_url(self._redis_url, decode_responses=True)
        return self._redis

    async def close(self) -> None:
        for task in [self._heartbeat_task, self._pull_task, self._subscribe_task]:
            if task and not task.done():
                task.cancel()
        if self._redis:
            await self._redis.aclose()
            self._redis = None

    def _service_key(self, service_name: str) -> str:
        return f"{SERVICE_KEY_PREFIX}{service_name}"

    def _channel_name(self, service_name: str) -> str:
        return f"{CHANNEL_PREFIX}{service_name}"

    async def register(self, instance: ServiceInstance) -> None:
        r = await self._get_redis()
        key = self._service_key(instance.service_name)
        value = json.dumps(instance.to_dict())
        await r.hset(key, instance.address, value)
        await r.expire(key, int(self._heartbeat_ttl))
        self._registered_instances[instance.address] = instance
        await r.publish(
            self._channel_name(instance.service_name),
            json.dumps({"event": "register", "instance": instance.to_dict()}),
        )
        logger.info("Registered %s at %s", instance.service_name, instance.address)

    async def deregister(self, instance: ServiceInstance) -> None:
        r = await self._get_redis()
        key = self._service_key(instance.service_name)
        await r.hdel(key, instance.address)
        self._registered_instances.pop(instance.address, None)
        await r.publish(
            self._channel_name(instance.service_name),
            json.dumps({"event": "deregister", "instance": instance.to_dict()}),
        )
        logger.info("Deregistered %s at %s", instance.service_name, instance.address)

    async def discover(self, service_name: str) -> list[ServiceInstance]:
        r = await self._get_redis()
        key = self._service_key(service_name)
        raw = await r.hgetall(key)
        instances = []
        for value in raw.values():
            instances.append(ServiceInstance.from_dict(json.loads(value)))
        self._discovered_services[service_name] = instances
        return instances

    async def heartbeat(self) -> None:
        for instance in list(self._registered_instances.values()):
            try:
                r = await self._get_redis()
                key = self._service_key(instance.service_name)
                value = json.dumps(instance.to_dict())
                await r.hset(key, instance.address, value)
                await r.expire(key, int(self._heartbeat_ttl))
            except Exception as e:
                logger.error("Heartbeat failed for %s: %s", instance.address, e)

    async def start_heartbeat(self) -> None:
        self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())

    async def _heartbeat_loop(self) -> None:
        while True:
            try:
                await self.heartbeat()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("Heartbeat loop error: %s", e)
            await asyncio.sleep(self._heartbeat_interval)

    async def start_discovery(self, service_name: str) -> None:
        await self.discover(service_name)
        self._pull_task = asyncio.create_task(self._pull_loop(service_name))
        self._subscribe_task = asyncio.create_task(self._subscribe_loop(service_name))

    async def _pull_loop(self, service_name: str) -> None:
        while True:
            try:
                await self.discover(service_name)
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("Pull loop error for %s: %s", service_name, e)
            await asyncio.sleep(self._pull_interval)

    async def _subscribe_loop(self, service_name: str) -> None:
        try:
            r = await self._get_redis()
            pubsub = r.pubsub()
            channel = self._channel_name(service_name)
            await pubsub.subscribe(channel)
            async for message in pubsub.listen():
                if message["type"] == "message":
                    data = json.loads(message["data"])
                    event = data.get("event")
                    instance_data = data.get("instance", {})
                    instance = ServiceInstance.from_dict(instance_data)
                    if event == "register":
                        current = self._discovered_services.get(service_name, [])
                        addresses = {i.address for i in current}
                        if instance.address not in addresses:
                            current.append(instance)
                        self._discovered_services[service_name] = current
                    elif event == "deregister":
                        current = self._discovered_services.get(service_name, [])
                        self._discovered_services[service_name] = [
                            i for i in current if i.address != instance.address
                        ]
                    queues = self._subscribers.get(service_name, [])
                    for q in queues:
                        await q.put(data)
        except asyncio.CancelledError:
            pass
        except Exception as e:
            logger.error("Subscribe loop error for %s: %s", service_name, e)

    def subscribe(self, service_name: str) -> asyncio.Queue:
        if service_name not in self._subscribers:
            self._subscribers[service_name] = []
        q = asyncio.Queue()
        self._subscribers[service_name].append(q)
        return q

    def get_discovered(self, service_name: str) -> list[ServiceInstance]:
        return self._discovered_services.get(service_name, [])
