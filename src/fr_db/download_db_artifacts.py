"""Download immutable DB checkpoint artifacts with bounded GitHub REST traffic."""
import argparse
import hashlib
import json
import os
import random
import re
import shutil
import threading
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import requests

FILES = {"stores.jsonl.zst", "state.frames.zst", "finalize.json"}
NAME = re.compile(r"frt-db-output-[A-Za-z0-9-]+")
API = "https://api.github.com"
MAX_RETRIES = 8


class Gate:
    def __init__(self, interval=0.55):
        self.interval = interval
        self.lock = threading.Lock()
        self.next = 0.0

    def wait(self):
        while True:
            with self.lock:
                now = time.monotonic()
                if now >= self.next:
                    self.next = now + self.interval
                    return
                delay = self.next - now
            time.sleep(delay)

    def pause(self, seconds):
        with self.lock:
            self.next = max(self.next, time.monotonic() + seconds)


def backoff(response, attempt):
    if response is not None:
        retry = response.headers.get("Retry-After", "")
        if retry.isdecimal():
            return max(1, int(retry))
        if response.headers.get("X-RateLimit-Remaining") == "0":
            reset = response.headers.get("X-RateLimit-Reset", "")
            if reset.isdecimal():
                return max(1, int(reset) - time.time() + 2)
        if response.status_code in (403, 429):
            return min(300, 60 * 2 ** attempt) + random.random()
    return min(120, 2 ** attempt) + random.random()


def transient(response):
    if response.status_code in (408, 429, 500, 502, 503, 504):
        return True
    return response.status_code == 403 and (
        response.headers.get("Retry-After") is not None
        or response.headers.get("X-RateLimit-Remaining") == "0"
        or "rate limit" in response.text.lower()
        or "abuse" in response.text.lower()
    )


def api_get(session, url, gate, token, params=None, redirect=True):
    for attempt in range(MAX_RETRIES):
        gate.wait()
        response = None
        try:
            response = session.get(url, params=params, headers={
                "Authorization": "Bearer " + token,
                "Accept": "application/vnd.github+json",
                "X-GitHub-Api-Version": "2022-11-28",
            }, timeout=(15, 60), allow_redirects=redirect)
            if not transient(response):
                response.raise_for_status()
                return response
            delay = backoff(response, attempt)
            print("DB_ARTIFACT_RETRY=" + json.dumps({"status": response.status_code, "delay": round(delay, 1), "attempt": attempt + 1}), flush=True)
            response.close()
            gate.pause(delay)
        except (requests.ConnectionError, requests.Timeout):
            gate.pause(backoff(None, attempt))
    raise RuntimeError("GitHub REST retry budget exhausted")


def list_artifacts(session, repo, run_id, gate, token):
    url = f"{API}/repos/{repo}/actions/runs/{run_id}/artifacts"
    items = {}
    page = 1
    while True:
        with api_get(session, url, gate, token, {"per_page": 100, "page": page}) as response:
            rows = response.json()["artifacts"]
        for row in rows:
            name = row["name"]
            if not NAME.fullmatch(name):
                continue
            if row["expired"] or name in items:
                raise RuntimeError("Expired or duplicate DB artifact: " + name)
            items[name] = row
        if len(rows) < 100:
            return list(items.values())
        page += 1


def extract_verified(archive, target, artifact):
    digest = artifact.get("digest")
    if digest:
        with archive.open("rb") as stream:
            actual = hashlib.file_digest(stream, "sha256").hexdigest()
        if digest != "sha256:" + actual:
            raise ValueError("Artifact ZIP SHA256 mismatch")
    with zipfile.ZipFile(archive) as z:
        names = z.namelist()
        if set(names) != FILES or len(names) != len(FILES):
            raise ValueError("Unexpected DB artifact members")
        for name in sorted(FILES):
            with z.open(name) as src, (target / name).open("wb") as dst:
                shutil.copyfileobj(src, dst, 1024 * 1024)
    meta = json.loads((target / "finalize.json").read_text())
    if meta.get("artifact") != artifact["name"]:
        raise ValueError("DB artifact identity mismatch")
    (target / ".download-id").write_text(str(artifact["id"]))


def download_one(repo, artifact, root, gate, token):
    name = artifact["name"]
    target = root / name
    marker = target / ".download-id"
    if target.exists():
        if marker.is_file() and marker.read_text() == str(artifact["id"]) and all((target / f).is_file() for f in FILES):
            return
        raise ValueError("Unexpected existing artifact directory: " + name)
    archive = root / ("." + name + ".zip.part")
    staging = root / ("." + name + ".extract")
    with requests.Session() as session:
        for attempt in range(MAX_RETRIES):
            archive.unlink(missing_ok=True)
            shutil.rmtree(staging, ignore_errors=True)
            try:
                url = f"{API}/repos/{repo}/actions/artifacts/{artifact['id']}/zip"
                with api_get(session, url, gate, token, redirect=False) as response:
                    if response.status_code != 302:
                        raise RuntimeError("Expected GitHub signed ZIP redirect")
                    location = response.headers["Location"]
                if not location.startswith("https://"):
                    raise ValueError("Unsafe artifact redirect")
                # No GitHub authorization header is forwarded to object storage.
                with session.get(location, stream=True, timeout=(15, 90)) as response:
                    if transient(response):
                        delay = backoff(response, attempt)
                        gate.pause(delay)
                        raise requests.ConnectionError("Temporary artifact storage response")
                    response.raise_for_status()
                    with archive.open("wb") as stream:
                        for chunk in response.iter_content(1024 * 1024):
                            stream.write(chunk)
                if archive.stat().st_size != int(artifact["size_in_bytes"]):
                    raise ValueError("Incomplete artifact ZIP")
                staging.mkdir()
                extract_verified(archive, staging, artifact)
                staging.rename(target)
                archive.unlink()
                return
            except (requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError, zipfile.BadZipFile, ValueError) as error:
                if attempt + 1 == MAX_RETRIES:
                    raise RuntimeError(f"Artifact {name} failed after retries: {type(error).__name__}") from None
                gate.pause(backoff(None, attempt))
                print("DB_ARTIFACT_FILE_RETRY=" + json.dumps({"artifact": name, "attempt": attempt+1, "error": type(error).__name__}), flush=True)
            finally:
                archive.unlink(missing_ok=True)
                shutil.rmtree(staging, ignore_errors=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--allow-empty", action="store_true")
    args = parser.parse_args()
    if not args.run_id.isdecimal():
        raise ValueError("Invalid run ID")
    repo, token = os.environ["GITHUB_REPOSITORY"], os.environ["GH_TOKEN"]
    args.output.mkdir(parents=True, exist_ok=True)
    gate = Gate()
    with requests.Session() as session:
        artifacts = list_artifacts(session, repo, args.run_id, gate, token)
    if not artifacts and not args.allow_empty:
        raise RuntimeError("No DB output artifacts")
    print("DB_ARTIFACT_DOWNLOAD_START=" + json.dumps({"run_id": args.run_id, "count": len(artifacts), "threads": 4, "bytes": sum(int(a["size_in_bytes"]) for a in artifacts)}), flush=True)
    with ThreadPoolExecutor(max_workers=15) as executor:
        futures = [executor.submit(download_one, repo, a, args.output, gate, token) for a in artifacts]
        for i, future in enumerate(as_completed(futures), 1):
            future.result()
            if i % 20 == 0 or i == len(artifacts):
                print(f"DB_ARTIFACT_DOWNLOAD_PROGRESS={i}/{len(artifacts)}", flush=True)


if __name__ == "__main__":
    main()
