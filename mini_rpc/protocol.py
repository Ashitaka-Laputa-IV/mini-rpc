import struct
from dataclasses import dataclass

MAGIC = 0x4D494E52
VERSION = 1
HEADER_FORMAT = "!IBI"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)


@dataclass
class ProtocolMessage:
    version: int
    body: bytes

    def encode(self) -> bytes:
        header = struct.pack(HEADER_FORMAT, MAGIC, self.version, len(self.body))
        return header + self.body

    @staticmethod
    def decode(data: bytes) -> "ProtocolMessage":
        if len(data) < HEADER_SIZE:
            raise ProtocolError("Data too short to decode header")
        magic, version, length = struct.unpack(HEADER_FORMAT, data[:HEADER_SIZE])
        if magic != MAGIC:
            raise ProtocolError(f"Invalid magic number: {magic:#010x}, expected {MAGIC:#010x}")
        if version != VERSION:
            raise ProtocolError(f"Unsupported version: {version}, expected {VERSION}")
        body = data[HEADER_SIZE : HEADER_SIZE + length]
        if len(body) != length:
            raise ProtocolError(f"Body length mismatch: expected {length}, got {len(body)}")
        return ProtocolMessage(version=version, body=body)


class ProtocolError(Exception):
    pass
