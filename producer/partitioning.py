"""Kafka's default key partitioner (murmur2), as in the Java client, for documentation and tests.

The producer sets librdkafka `partitioner=murmur2_random`, which matches the Java client for keyed
messages: partition = (murmur2(key) & 0x7fffffff) % num_partitions. Two products can hash to the
same partition (ADR-001); this module lets us state the real mapping instead of assuming one.
"""

from __future__ import annotations

_M = 0x5BD1E995
_SEED = 0x9747B28C
_MASK = 0xFFFFFFFF


def murmur2(data: bytes) -> int:
    """Kafka's murmur2 (org.apache.kafka.common.utils.Utils.murmur2), as a signed 32-bit int."""
    length = len(data)
    h = (_SEED ^ length) & _MASK
    n4 = length // 4
    for i in range(n4):
        k = int.from_bytes(data[i * 4 : i * 4 + 4], "little")
        k = (k * _M) & _MASK
        k ^= k >> 24
        k = (k * _M) & _MASK
        h = (h * _M) & _MASK
        h ^= k
    rem = length % 4
    tail = data[n4 * 4 :]
    if rem == 3:
        h ^= tail[2] << 16
    if rem >= 2:
        h ^= tail[1] << 8
    if rem >= 1:
        h ^= tail[0]
        h = (h * _M) & _MASK
    h ^= h >> 13
    h = (h * _M) & _MASK
    h ^= h >> 15
    return h - (1 << 32) if h & 0x80000000 else h


def partition_for(key: str, num_partitions: int) -> int:
    return (murmur2(key.encode("utf-8")) & 0x7FFFFFFF) % num_partitions
