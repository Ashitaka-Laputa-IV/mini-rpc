import pytest
from mini_rpc.loadbalancer import (
    RandomLoadBalancer,
    RoundRobinLoadBalancer,
    ConsistentHashLoadBalancer,
)
from mini_rpc.registry import ServiceInstance


def make_instances(n: int, service_name: str = "TestService") -> list[ServiceInstance]:
    return [
        ServiceInstance(service_name=service_name, host="127.0.0.1", port=9000 + i)
        for i in range(n)
    ]


class TestRandomLoadBalancer:
    def test_select_returns_instance(self):
        lb = RandomLoadBalancer()
        instances = make_instances(3)
        selected = lb.select(instances)
        assert selected in instances

    def test_select_empty_raises(self):
        lb = RandomLoadBalancer()
        with pytest.raises(ValueError, match="No available instances"):
            lb.select([])

    def test_select_single_instance(self):
        lb = RandomLoadBalancer()
        instances = make_instances(1)
        selected = lb.select(instances)
        assert selected == instances[0]

    def test_select_distributes(self):
        lb = RandomLoadBalancer()
        instances = make_instances(5)
        addresses = set()
        for _ in range(100):
            selected = lb.select(instances)
            addresses.add(selected.address)
        assert len(addresses) > 1


class TestRoundRobinLoadBalancer:
    def test_select_round_robin_order(self):
        lb = RoundRobinLoadBalancer()
        instances = make_instances(3)
        results = [lb.select(instances).port for _ in range(6)]
        assert results == [9000, 9001, 9002, 9000, 9001, 9002]

    def test_select_empty_raises(self):
        lb = RoundRobinLoadBalancer()
        with pytest.raises(ValueError, match="No available instances"):
            lb.select([])

    def test_select_single_instance(self):
        lb = RoundRobinLoadBalancer()
        instances = make_instances(1)
        for _ in range(5):
            assert lb.select(instances) == instances[0]

    def test_separate_services_independent(self):
        lb = RoundRobinLoadBalancer()
        instances_a = make_instances(2, "ServiceA")
        instances_b = make_instances(3, "ServiceB")
        assert lb.select(instances_a).port == 9000
        assert lb.select(instances_b).port == 9000
        assert lb.select(instances_a).port == 9001


class TestConsistentHashLoadBalancer:
    def test_select_returns_instance(self):
        lb = ConsistentHashLoadBalancer()
        instances = make_instances(3)
        selected = lb.select(instances, key="test-key")
        assert selected in instances

    def test_select_empty_raises(self):
        lb = ConsistentHashLoadBalancer()
        with pytest.raises(ValueError, match="No available instances"):
            lb.select([])

    def test_same_key_same_instance(self):
        lb = ConsistentHashLoadBalancer()
        instances = make_instances(5)
        results = [lb.select(instances, key="consistent-key") for _ in range(10)]
        assert all(r.address == results[0].address for r in results)

    def test_different_keys_distribute(self):
        lb = ConsistentHashLoadBalancer()
        instances = make_instances(10)
        addresses = set()
        for i in range(50):
            selected = lb.select(instances, key=f"key-{i}")
            addresses.add(selected.address)
        assert len(addresses) > 1

    def test_ring_rebuilt_on_instance_change(self):
        lb = ConsistentHashLoadBalancer()
        instances = make_instances(3)
        lb.select(instances, key="test")
        new_instances = make_instances(5)
        selected = lb.select(new_instances, key="test")
        assert selected in new_instances
