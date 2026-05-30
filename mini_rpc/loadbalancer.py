import bisect
import hashlib
import random
from abc import ABC, abstractmethod
from typing import List

from mini_rpc.registry import ServiceInstance


class LoadBalancer(ABC):
    @abstractmethod
    def select(self, instances: List[ServiceInstance], key: str = "") -> ServiceInstance:
        ...


class RandomLoadBalancer(LoadBalancer):
    def select(self, instances: List[ServiceInstance], key: str = "") -> ServiceInstance:
        if not instances:
            raise ValueError("No available instances")
        return random.choice(instances)


class RoundRobinLoadBalancer(LoadBalancer):
    def __init__(self):
        self._counters: dict[str, int] = {}

    def select(self, instances: List[ServiceInstance], key: str = "") -> ServiceInstance:
        if not instances:
            raise ValueError("No available instances")
        service_name = instances[0].service_name
        idx = self._counters.get(service_name, 0)
        selected = instances[idx % len(instances)]
        self._counters[service_name] = idx + 1
        return selected


class ConsistentHashLoadBalancer(LoadBalancer):
    def __init__(self, virtual_nodes: int = 150):
        self._virtual_nodes = virtual_nodes
        self._ring: dict[str, list[tuple[int, ServiceInstance]]] = {}

    def _build_ring(self, instances: List[ServiceInstance]) -> list[tuple[int, ServiceInstance]]:
        service_name = instances[0].service_name
        ring: list[tuple[int, ServiceInstance]] = []
        for instance in instances:
            for i in range(self._virtual_nodes):
                vnode_key = f"{instance.address}#vn{i}"
                hash_val = self._hash(vnode_key)
                ring.append((hash_val, instance))
        ring.sort(key=lambda x: x[0])
        self._ring[service_name] = ring
        return ring

    def _hash(self, key: str) -> int:
        digest = hashlib.md5(key.encode()).hexdigest()
        return int(digest[:8], 16)

    def select(self, instances: List[ServiceInstance], key: str = "") -> ServiceInstance:
        if not instances:
            raise ValueError("No available instances")
        service_name = instances[0].service_name
        ring = self._ring.get(service_name)
        if ring is None or len(ring) != len(instances) * self._virtual_nodes:
            ring = self._build_ring(instances)

        hash_val = self._hash(key or service_name)
        idx = bisect.bisect_right([h for h, _ in ring], hash_val)
        if idx >= len(ring):
            idx = 0
        return ring[idx][1]
