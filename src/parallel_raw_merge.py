"""Merge independently verified Raw fragments without decompressing them again."""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import os


def active_seconds(intervals):
    total = 0.0
    end = None
    for start, stop in sorted(intervals):
        if end is None or start >= end:
            total += stop - start
            end = stop
        elif stop > end:
            total += stop - end
            end = stop
    return total


def append_verified_parts(writer, parts, workers):
    """Write disjoint byte ranges in parallel; preserve deterministic index order.

    Each part must be a private, finalized FramedRawWriter and its SHA256.
    Its source bodies and lease identities were already verified by read_worker.
    """
    if writer._closed:
        raise ValueError("Cannot append to a closed Raw writer")
    writer._fp.flush()
    base = writer._fp.tell()
    cursor = base
    seen_stores = set(writer.stores)
    seen_names = set(writer.checks)
    new_stores, new_checks, jobs = {}, {}, []
    raw_bytes = 0
    for part, expected_sha in parts:
        if not part._closed or part.non_db_responses or part._non_db_buf:
            raise ValueError("Expected sealed store-only Raw fragment")
        if seen_stores.intersection(part.stores) or seen_names.intersection(part.checks):
            raise ValueError("Duplicate store or response across Raw fragments")
        length = part.frames_path.stat().st_size
        names = set()
        counted = 0
        for sid, responses in part.stores.items():
            target = {}
            for name, entry in responses.items():
                offset, size, inner_offset, inner_size, sha = entry
                if (name in names or part.checks.get(name) != sha or offset < 0
                        or size <= 0 or offset + size > length or inner_offset < 0 or inner_size < 0):
                    raise ValueError("Invalid sealed Raw fragment index")
                target[name] = [cursor + offset, size, inner_offset, inner_size, sha]
                names.add(name)
                counted += inner_size
            new_stores[sid] = target
        if names != set(part.checks) or counted != part.raw_bytes:
            raise ValueError("Sealed Raw fragment inventory mismatch")
        seen_stores.update(part.stores)
        seen_names.update(part.checks)
        new_checks.update(part.checks)
        jobs.append((part.frames_path, cursor, length, expected_sha))
        cursor += length
        raw_bytes += part.raw_bytes
    fd = writer._fp.fileno()
    os.ftruncate(fd, cursor)

    def copy(job):
        path, offset, length, expected_sha = job
        digest = hashlib.sha256()
        copied = 0
        with path.open("rb") as source:
            while True:
                data = source.read(1024 * 1024)
                if not data:
                    break
                if copied + len(data) > length:
                    raise ValueError("Raw fragment grew during merge")
                digest.update(data)
                view = memoryview(data)
                while view:
                    n = os.pwrite(fd, view, offset + copied)
                    if n <= 0:
                        raise OSError("Incomplete Raw positional write")
                    copied += n
                    view = view[n:]
        if copied != length or digest.hexdigest() != expected_sha:
            raise ValueError("Raw fragment changed after validation")

    with ThreadPoolExecutor(max_workers=workers) as pool:
        list(pool.map(copy, jobs))
    writer._fp.seek(cursor)
    writer.stores.update(new_stores)
    writer.checks.update(new_checks)
    writer.raw_bytes += raw_bytes
