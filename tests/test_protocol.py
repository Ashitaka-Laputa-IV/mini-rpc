import pytest
from mini_rpc.protocol import ProtocolMessage, ProtocolError, MAGIC, VERSION, HEADER_SIZE


class TestProtocolMessage:
    def test_encode_decode_roundtrip(self):
        original = ProtocolMessage(version=VERSION, body=b"hello world")
        encoded = original.encode()
        decoded = ProtocolMessage.decode(encoded)
        assert decoded.version == original.version
        assert decoded.body == original.body

    def test_encode_header_has_magic(self):
        import struct
        msg = ProtocolMessage(version=VERSION, body=b"test")
        encoded = msg.encode()
        magic = struct.unpack("!I", encoded[:4])[0]
        assert magic == MAGIC

    def test_encode_header_has_version(self):
        import struct
        msg = ProtocolMessage(version=VERSION, body=b"test")
        encoded = msg.encode()
        version = struct.unpack("!B", encoded[4:5])[0]
        assert version == VERSION

    def test_encode_header_has_length(self):
        import struct
        body = b"hello"
        msg = ProtocolMessage(version=VERSION, body=body)
        encoded = msg.encode()
        length = struct.unpack("!I", encoded[5:9])[0]
        assert length == len(body)

    def test_encode_total_size(self):
        body = b"hello"
        msg = ProtocolMessage(version=VERSION, body=body)
        encoded = msg.encode()
        assert len(encoded) == HEADER_SIZE + len(body)

    def test_decode_empty_body(self):
        msg = ProtocolMessage(version=VERSION, body=b"")
        encoded = msg.encode()
        decoded = ProtocolMessage.decode(encoded)
        assert decoded.body == b""

    def test_decode_large_body(self):
        body = b"x" * 100000
        msg = ProtocolMessage(version=VERSION, body=body)
        encoded = msg.encode()
        decoded = ProtocolMessage.decode(encoded)
        assert decoded.body == body

    def test_decode_data_too_short(self):
        with pytest.raises(ProtocolError, match="Data too short"):
            ProtocolMessage.decode(b"\x00\x01")

    def test_decode_invalid_magic(self):
        import struct
        bad_magic = struct.pack("!IBI", 0xDEADBEEF, VERSION, 4) + b"test"
        with pytest.raises(ProtocolError, match="Invalid magic number"):
            ProtocolMessage.decode(bad_magic)

    def test_decode_unsupported_version(self):
        import struct
        bad_version = struct.pack("!IBI", MAGIC, 99, 4) + b"test"
        with pytest.raises(ProtocolError, match="Unsupported version"):
            ProtocolMessage.decode(bad_version)

    def test_decode_body_length_mismatch(self):
        import struct
        header = struct.pack("!IBI", MAGIC, VERSION, 100)
        with pytest.raises(ProtocolError, match="Body length mismatch"):
            ProtocolMessage.decode(header + b"short")

    def test_decode_ignores_trailing_data(self):
        msg = ProtocolMessage(version=VERSION, body=b"hello")
        encoded = msg.encode() + b"trailing garbage"
        decoded = ProtocolMessage.decode(encoded)
        assert decoded.body == b"hello"
