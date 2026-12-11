"""Deterministic, disjoint work partitioning shared by the crawlers.

Every unit of work (a registered source, a Common Crawl file) has a stable key. Shard `i/n` owns a key when the
SHA-256 of the key, taken as an integer, is congruent to i-1 modulo n. Any key belongs to exactly one shard, whatever
the order or size of the input, so concurrent shards never repeat each other's work and the union is complete.
"""
import hashlib


def parse(spec):
    """Parse `i/n` (1-based index) into (index, total)."""
    try:
        index, total = (int(part) for part in spec.split("/"))
    except ValueError:
        raise ValueError("shard must look like INDEX/TOTAL, for example 2/8") from None
    if not 1 <= index <= total <= 256:
        raise ValueError("shard index must satisfy 1 <= INDEX <= TOTAL <= 256")
    return index, total


def owns(key, index, total):
    return int.from_bytes(hashlib.sha256(key.encode("utf-8")).digest(), "big") % total == index - 1


def select(keys, spec):
    """Keys owned by shard `spec`, in their original order; all keys when spec is None."""
    if spec is None:
        return list(keys)
    index, total = parse(spec)
    return [k for k in keys if owns(k, index, total)]
