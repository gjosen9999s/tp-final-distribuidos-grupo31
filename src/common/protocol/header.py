"""Header común de los mensajes internos: originNode + msgSeq."""

from .binary import Reader, serialize_uint16, serialize_uint32


def serialize_internal_header(origin_node: int, msg_seq: int) -> bytes:
    if origin_node < 0 or origin_node > 0xFFFF:
        raise ValueError("origin_node inválido")

    if msg_seq < 0 or msg_seq > 0xFFFFFFFF:
        raise ValueError("msg_seq inválido")

    return serialize_uint16(origin_node) + serialize_uint32(msg_seq)


def read_internal_header(reader: Reader) -> tuple[int, int]:
    origin_node = reader.uint16()
    msg_seq = reader.uint32()

    return origin_node, msg_seq
