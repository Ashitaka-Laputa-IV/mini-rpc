import pickle
from typing import Any

from mini_rpc.proto import RpcRequest, RpcResponse


class Serializer:
    @staticmethod
    def serialize_args(*args: Any) -> dict[str, bytes]:
        result = {}
        for i, arg in enumerate(args):
            result[str(i)] = pickle.dumps(arg)
        return result

    @staticmethod
    def serialize_kwargs(**kwargs: Any) -> dict[str, bytes]:
        return {k: pickle.dumps(v) for k, v in kwargs.items()}

    @staticmethod
    def deserialize_args(args_map: dict[str, bytes]) -> list[Any]:
        items = [(int(k), pickle.loads(v)) for k, v in args_map.items()]
        items.sort(key=lambda x: x[0])
        return [v for _, v in items]

    @staticmethod
    def deserialize_kwargs(kwargs_map: dict[str, bytes]) -> dict[str, Any]:
        return {k: pickle.loads(v) for k, v in kwargs_map.items()}

    @staticmethod
    def serialize_result(result: Any) -> bytes:
        return pickle.dumps(result)

    @staticmethod
    def deserialize_result(data: bytes) -> Any:
        return pickle.loads(data)

    @staticmethod
    def encode_request(request: RpcRequest) -> bytes:
        return request.SerializeToString()

    @staticmethod
    def decode_request(data: bytes) -> RpcRequest:
        request = RpcRequest()
        request.ParseFromString(data)
        return request

    @staticmethod
    def encode_response(response: RpcResponse) -> bytes:
        return response.SerializeToString()

    @staticmethod
    def decode_response(data: bytes) -> RpcResponse:
        response = RpcResponse()
        response.ParseFromString(data)
        return response
