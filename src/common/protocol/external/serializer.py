"""Serializador binario propio (big-endian). 

Formato de cada tipo en el wire:
  uint8 / uint16 / uint32 : N bytes big-endian
  bool                    : 1 byte (0 / 1)
  string                  : [ uint32 largo ][ bytes UTF-8 ]
  bytes                   : [ uint32 largo ][ bytes crudos ]   -> imagen
  list                    : [ uint32 cantidad ][ item 1 ][ item 2 ] ...
"""

from ..constants import (
    BOOL_SIZE,
    EXT_BATCH,
    EXT_EOF,
    EXT_ERROR,
    EXT_RESULT,
    ExternalType,
    UINT8_SIZE,
    UINT16_SIZE,
    UINT32_SIZE,
)
from ...model.article import Article
from ..binary import (
    Reader,
    deserialize_bool,
    deserialize_bytes,
    deserialize_string,
    deserialize_stringlist,
    deserialize_uint16,
    deserialize_uint32,
    deserialize_uint8,
    serialize_bool,
    serialize_bytes,
    serialize_list,
    serialize_string,
    serialize_stringlist,
    serialize_uint16,
    serialize_uint32,
    serialize_uint8,
)
from ..payloads import (
    deserialize_q1_payload,
    deserialize_q2_payload,
    deserialize_q3_payload,
    deserialize_q4_payload,
    deserialize_q5_payload,
    read_word_count,
    serialize_q1_payload,
    serialize_q2_payload,
    serialize_q3_payload,
    serialize_q4_payload,
    serialize_q5_payload,
    serialize_word_count,
)


def serialize_article(article):
    return (
        serialize_uint32(article.docId)
        + serialize_string(article.name)
        + serialize_string(article.url)
        + serialize_uint32(article.dateModified)
        + serialize_uint8(article.inLanguage)
        + serialize_uint8(article.sectionsFlags)
        + serialize_string(article.abstract)
        + serialize_string(article.imageUrl)
    )


def deserialize_article(reader):
    return Article(
        docId=reader.uint32(),
        name=reader.string(),
        url=reader.string(),
        dateModified=reader.uint32(),
        inLanguage=reader.uint8(),
        sectionsFlags=reader.uint8(),
        abstract=reader.string(),
        imageUrl=reader.string(),
    )


def serialize_batch(batch_seq, articles):
    return (
        serialize_uint8(EXT_BATCH)
        + serialize_uint32(batch_seq)
        + serialize_uint32(len(articles))
        + b"".join(serialize_article(article) for article in articles)
    )


def deserialize_batch(reader):
    batch_seq = reader.uint32()
    count = reader.uint32()
    articles = [deserialize_article(reader) for _ in range(count)]
    return batch_seq, articles


def serialize_eof(total_articles, total_batches):
    return (
        serialize_uint8(EXT_EOF)
        + serialize_uint32(total_articles)
        + serialize_uint32(total_batches)
    )


def deserialize_eof(reader):
    return {
        "totalArticles": reader.uint32(),
        "totalBatches": reader.uint32(),
    }


def serialize_result(result_type, doc_id, part_id, flags, payload):
    return (
        serialize_uint8(EXT_RESULT)
        + serialize_uint8(result_type)
        + serialize_uint32(doc_id)
        + serialize_uint32(part_id)
        + serialize_uint8(flags)
        + serialize_bytes(payload)
    )


def deserialize_result(reader):
    return {
        "resultType": reader.uint8(),
        "docId": reader.uint32(),
        "partId": reader.uint32(),
        "flags": reader.uint8(),
        "payload": reader.bytes(),
    }


def serialize_error(code, message):
    return (
        serialize_uint8(EXT_ERROR)
        + serialize_uint32(code)
        + serialize_string(message)
    )


def deserialize_error(reader):
    return {"code": reader.uint32(), "message": reader.string()}


def deserialize_message(payload):
    
    reader = Reader(payload)
    msg_type = reader.uint8()
    
    if msg_type == ExternalType.BATCH:
        batch_seq, articles = deserialize_batch(reader)
        return ExternalType.BATCH, {
            "batch_seq": batch_seq,
            "articles": articles,
        }
    
    if msg_type == ExternalType.EOF:
        return ExternalType.EOF, deserialize_eof(reader)
    
    if msg_type == ExternalType.RESULT:
        return ExternalType.RESULT, deserialize_result(reader)
    
    if msg_type == ExternalType.ERROR:
        return ExternalType.ERROR, deserialize_error(reader)
    
    raise ValueError(f"tipo externo desconocido: {msg_type}")
