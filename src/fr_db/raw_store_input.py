"""Route verified HF Raw HTTP evidence for store-level DB tasks."""
import hashlib
import io
import tarfile

import zstandard

from menu_core import canonical_store_uuid
from raw_capture import documents_from_hf_raw
from release_policy import validate_partial_manifest


def evidence_paths(store):
    paths = {row["path"] for row in store.get("catalog_responses") or []}
    if store.get("response_path"):
        paths.add(store["response_path"])
    check = store.get("promo_recheck") or {}
    if check.get("second_response_path"):
        paths.add(check["second_response_path"])
    paths.update(check.get("second_catalog_response_paths") or [])
    return paths


class HashingStream:
    def __init__(self, source):
        self.source = source
        self.digest = hashlib.sha256()

    def read(self, size):
        block = self.source.read(size)
        self.digest.update(block)
        return block


def manifest_tasks(manifest):
    """Canonical store roster and evidence references, without reading Raw bodies."""
    if manifest.get("complete") is True:
        successful, failed = manifest["stores"], []
    elif manifest.get("complete") is False and manifest.get("partial_replayable") is True:
        successful, failed = validate_partial_manifest(manifest)
    else:
        raise ValueError("HF Raw batch has not passed verification")

    stores = {}
    needed = set()
    if any(row.get("success") is not True for row in successful):
        raise ValueError("Incomplete capture in a verified Raw batch")
    for row in successful + failed:
        sid = canonical_store_uuid(row["store_uuid"], row["store_url"])
        if not sid:
            raise ValueError("Missing canonical store ID")
        task = stores.setdefault(sid, {"captures": [], "excluded": False})
        if row.get("success") is True:
            paths = evidence_paths(row)
            needed.update(paths)
            task["captures"].append(row)
        else:
            task["excluded"] = True

    expected = manifest["responses"]
    if not needed.issubset(expected):
        raise ValueError("Store evidence is missing from the Raw manifest")
    return stores, needed


def route_archive(source, manifest, output, assignments=None):
    """Read and hash Raw once; route each compressed frame to its assigned worker."""
    stores, needed = manifest_tasks(manifest)
    expected = manifest["responses"]
    partitioned = assignments is not None
    outputs = output if partitioned else {0: output}
    owners = {}
    for sid, task in stores.items():
        worker = assignments[sid] if partitioned else 0
        if worker not in outputs:
            raise ValueError("Missing assigned evidence output")
        for row in task["captures"]:
            for name in evidence_paths(row):
                owners.setdefault(name, set()).add(worker)
    seen = set()
    frames = {worker: {} for worker in outputs}
    archive_source = HashingStream(source)
    compressor = zstandard.ZstdCompressor(level=3)
    with tarfile.open(fileobj=archive_source, mode="r|gz") as archive:
        for member in archive:
            if not member.isfile():
                continue
            name = member.name
            if name in seen or name not in expected:
                raise ValueError("Duplicate or unknown HF Raw member")
            seen.add(name)
            digest = hashlib.sha256()
            with archive.extractfile(member) as body:
                targets = owners.get(name, ())
                offsets = {worker: outputs[worker].tell() for worker in targets}
                encoder = compressor.compressobj() if targets else None
                for block in iter(lambda: body.read(1024 * 1024), b""):
                    digest.update(block)
                    if encoder is not None:
                        compressed = encoder.compress(block)
                        for worker in targets:
                            outputs[worker].write(compressed)
                if encoder is not None:
                    tail = encoder.flush()
                    for worker in targets:
                        stream = outputs[worker]
                        stream.write(tail)
                        offset = offsets[worker]
                        frames[worker][name] = [offset, stream.tell() - offset, expected[name], member.size]
            if digest.hexdigest() != expected[name]:
                raise ValueError("HF Raw member checksum mismatch")
    while archive_source.read(1024 * 1024):
        pass
    if archive_source.digest.hexdigest() != manifest["archive_sha256"] or seen != set(expected):
        raise ValueError("HF Raw archive checksum or member inventory mismatch")

    for sid, task in stores.items():
        task["batch_id"] = manifest["batch_id"]
        worker = assignments[sid] if partitioned else 0
        task["responses"] = {name: frames[worker][name] for row in task["captures"] for name in sorted(evidence_paths(row))}
    return stores


class StoreEvidence:
    def __init__(self, frames, read_range):
        self.frames = frames
        self.read_range = read_range
        self._frame_cache = {}

    def getmembers(self):
        return [tarfile.TarInfo(name) for name in self.frames]

    def extractfile(self, member):
        entry = self.frames[member.name]
        if len(entry) == 5:
            foff, fsize, ioff, isize, _ = entry
            key = (foff, fsize)
            if key not in self._frame_cache:
                compressed = self.read_range(foff, fsize)
                if len(compressed) != fsize:
                    raise ValueError("Truncated store evidence")
                self._frame_cache[key] = zstandard.ZstdDecompressor().decompress(compressed)
            body = self._frame_cache[key][ioff:ioff + isize]
            if len(body) != isize:
                raise ValueError("Store evidence size mismatch")
            return io.BytesIO(body)
        offset, size, _, original = entry
        compressed = self.read_range(offset, size)
        if len(compressed) != size:
            raise ValueError("Truncated store evidence")
        with zstandard.ZstdDecompressor().stream_reader(io.BytesIO(compressed)) as stream:
            body = stream.read(original + 1)
        if len(body) != original:
            raise ValueError("Store evidence size mismatch")
        return io.BytesIO(body)


def decode_store_task(task, read_range):
    """Run FR decoding, verification and canonical deduplication for one store."""
    if not task["captures"]:
        return None, task["excluded"]
    frames = task["responses"]
    quarantined = []
    documents = documents_from_hf_raw(
        StoreEvidence(frames, read_range),
        {"stores": task["captures"], "complete": True, "batch_id": task["batch_id"],
         "responses": {name: (frame[4] if len(frame) == 5 else frame[2]) for name, frame in frames.items()}},
        quarantined_store_uuids=quarantined,
    )
    if len(documents) > 1:
        raise ValueError("Task contains multiple stores")
    return (documents[0], False) if documents else (None, bool(quarantined) or task["excluded"])
