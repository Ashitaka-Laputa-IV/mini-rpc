import pytest
from mini_rpc.serializer import Serializer
from mini_rpc.proto import RpcRequest, RpcResponse


class TestSerializerArgsKwargs:
    def test_serialize_deserialize_args(self):
        args = Serializer.serialize_args(1, "hello", 3.14)
        deserialized = Serializer.deserialize_args(args)
        assert deserialized == [1, "hello", 3.14]

    def test_serialize_deserialize_kwargs(self):
        kwargs = Serializer.serialize_kwargs(name="world", count=42)
        deserialized = Serializer.deserialize_kwargs(kwargs)
        assert deserialized == {"name": "world", "count": 42}

    def test_serialize_deserialize_empty_args(self):
        args = Serializer.serialize_args()
        deserialized = Serializer.deserialize_args(args)
        assert deserialized == []

    def test_serialize_deserialize_empty_kwargs(self):
        kwargs = Serializer.serialize_kwargs()
        deserialized = Serializer.deserialize_kwargs(kwargs)
        assert deserialized == {}

    def test_serialize_deserialize_complex_objects(self):
        data = {"key": [1, 2, 3], "nested": {"a": True}}
        args = Serializer.serialize_args(data)
        deserialized = Serializer.deserialize_args(args)
        assert deserialized == [data]

    def test_args_order_preserved(self):
        args = Serializer.serialize_args("first", "second", "third")
        deserialized = Serializer.deserialize_args(args)
        assert deserialized == ["first", "second", "third"]


class TestSerializerResult:
    def test_serialize_deserialize_result(self):
        result = {"status": "ok", "data": [1, 2, 3]}
        serialized = Serializer.serialize_result(result)
        deserialized = Serializer.deserialize_result(serialized)
        assert deserialized == result

    def test_serialize_deserialize_none(self):
        serialized = Serializer.serialize_result(None)
        deserialized = Serializer.deserialize_result(serialized)
        assert deserialized is None

    def test_serialize_deserialize_exception(self):
        exc = ValueError("something went wrong")
        serialized = Serializer.serialize_result(exc)
        deserialized = Serializer.deserialize_result(serialized)
        assert isinstance(deserialized, ValueError)
        assert str(deserialized) == "something went wrong"


class TestSerializerProtobuf:
    def test_encode_decode_request(self):
        request = RpcRequest(
            request_id="test-123",
            service_name="HelloService",
            method_name="say_hello",
        )
        encoded = Serializer.encode_request(request)
        decoded = Serializer.decode_request(encoded)
        assert decoded.request_id == "test-123"
        assert decoded.service_name == "HelloService"
        assert decoded.method_name == "say_hello"

    def test_encode_decode_request_with_args(self):
        args = Serializer.serialize_args("world", 42)
        kwargs = Serializer.serialize_kwargs(greeting="hi")
        request = RpcRequest(
            request_id="test-456",
            service_name="HelloService",
            method_name="say_hello",
            args=args,
            kwargs=kwargs,
        )
        encoded = Serializer.encode_request(request)
        decoded = Serializer.decode_request(encoded)
        assert decoded.request_id == "test-456"
        deserialized_args = Serializer.deserialize_args(decoded.args)
        assert deserialized_args == ["world", 42]
        deserialized_kwargs = Serializer.deserialize_kwargs(decoded.kwargs)
        assert deserialized_kwargs == {"greeting": "hi"}

    def test_encode_decode_response(self):
        response = RpcResponse(
            request_id="test-789",
            code=0,
            message="success",
            data=Serializer.serialize_result({"result": "hello"}),
        )
        encoded = Serializer.encode_response(response)
        decoded = Serializer.decode_response(encoded)
        assert decoded.request_id == "test-789"
        assert decoded.code == 0
        assert decoded.message == "success"
        result = Serializer.deserialize_result(decoded.data)
        assert result == {"result": "hello"}

    def test_encode_decode_error_response(self):
        response = RpcResponse(
            request_id="test-error",
            code=500,
            message="Internal error",
            data=b"",
        )
        encoded = Serializer.encode_response(response)
        decoded = Serializer.decode_response(encoded)
        assert decoded.code == 500
        assert decoded.message == "Internal error"
