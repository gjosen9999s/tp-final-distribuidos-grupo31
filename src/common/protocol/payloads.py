"""Serialización de payloads de resultados Q1-Q5."""

from .binary import (
    Reader,
    serialize_bytes,
    serialize_list,
    serialize_string,
    serialize_uint32,
)


def serialize_q1_payload(url, date_modified):
    return serialize_string(url) + serialize_uint32(date_modified)


def deserialize_q1_payload(payload):
    reader = Reader(payload)
    return {"url": reader.string(), "dateModified": reader.uint32()}


def serialize_q2_payload(name, url, image_url, image):
    return (
        serialize_string(name)
        + serialize_string(url)
        + serialize_string(image_url)
        + serialize_bytes(image)
    )


def deserialize_q2_payload(payload):
    reader = Reader(payload)
    return {
        "name": reader.string(),
        "url": reader.string(),
        "imageUrl": reader.string(),
        "image": reader.bytes(),
    }


def serialize_q3_payload(words):
    return serialize_list(words, serialize_string)


def deserialize_q3_payload(payload):
    return Reader(payload).list(lambda reader: reader.string())


def serialize_word_count(pair):
    word, count = pair
    return serialize_string(word) + serialize_uint32(count)


def read_word_count(reader):
    return reader.string(), reader.uint32()


def serialize_q4_payload(pairs):
    return serialize_list(pairs, serialize_word_count)


def deserialize_q4_payload(payload):
    return Reader(payload).list(read_word_count)


def serialize_q5_payload(url, word_count):
    return serialize_string(url) + serialize_uint32(word_count)


def deserialize_q5_payload(payload):
    reader = Reader(payload)
    return {"url": reader.string(), "wordCount": reader.uint32()}
