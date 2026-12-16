"""Capture all native Uber Eats catalog pages; never replace or forge the HTTP Raw bodies."""
from __future__ import annotations

import json
import os
import time
import threading
from concurrent.futures import Future, ThreadPoolExecutor
from pathlib import Path
import requests
from menu_core import global_limiter, response_retry_after

CATALOG_API = "https://www.ubereats.com/api/getCatalogPresentationV2"
DEEP_OFFSET_BOUNDARY = 1000
PARTIAL_CATALOG_REASONS = frozenset({
    "deep_offset_boundary", "parent_sku_union", "whole_store_sku_union",
    "metadata_refresh_unavailable", "metadata_roster_union", "metadata_roster_incomplete",
})


def is_recoverable_catalog_failure(error):
    """Known catalog partition failures eligible for an *explicitly marked*
    partial Raw snapshot. A failed store is never published as freshly
    verified and its prior data stays unchanged. Do not whitelist general
    network/timeouts, 403, invalid HTTP or unknown parsing failures.
    """
    message = str(error or "")
    return any(marker in message for marker in (
        "native code 500",
        "previously seen native parent SKUs",
        "native subsection UUIDs unavailable",
    ))



def _section_ids(data):
    ids = []
    seen = set()
    aisles = data.get("aisles") or {}
    if not isinstance(aisles, dict):
        return ids
    for entries in aisles.values():
        if not isinstance(entries, list):
            continue
        for entry in entries:
            if not isinstance(entry, dict):
                continue
            section = entry.get("catalogSectionUUID")
            if isinstance(section, str) and section and section not in seen:
                ids.append(section)
                seen.add(section)
    return ids


def _catalog_entries(body):
    data = body.get("data") if isinstance(body, dict) else None
    if isinstance(body, dict) and body.get("status") == "failure":
        raise ValueError("getCatalogPresentationV2 returned native failure")
    if not isinstance(data, dict) or "catalog" not in data:
        raise ValueError("getCatalogPresentationV2 is missing its catalog field")
    paging = data.get("pagingInfo")
    if not isinstance(paging, dict) or type(paging.get("hasMore")) is not bool:
        raise ValueError("getCatalogPresentationV2 has invalid paging metadata")
    catalog = data["catalog"]
    # Uber legitimately returns catalog=null on empty *intermediate* and
    # terminal pages. The response is HTTP 200 with a valid pagingInfo object;
    # use hasMore/offset, not catalog existence, to determine completion.
    if catalog is None:
        catalog = []
    if not isinstance(catalog, list):
        raise ValueError("getCatalogPresentationV2 catalog has unsupported type")
    return data, catalog


def _item_count(entries):
    return sum(len(((entry.get("payload") or {}).get("standardItemsPayload") or {})
                   .get("catalogItems") or []) for entry in entries if isinstance(entry, dict))


class _DeepOffsetRejected(ValueError):
    """Uber returned a verified application-level 500 for a deep page."""


class NativeMetadataUnavailable(ValueError):
    """A non-authoritative metadata refresh; keep prior valid evidence."""


class _AccessRejected(RuntimeError):
    """Upstream explicitly refused this request; do not retry or bypass."""


class _UpstreamRateLimit(ValueError):
    """HTTP 429 or Uber's HTTP-200 application error code 429."""


def _check_rate_limit(response, body, attempt):
    data = body.get("data") if isinstance(body, dict) else None
    application_code = (
        str(data.get("code") or "") if isinstance(data, dict)
        and body.get("status") == "failure" else ""
    )
    if response.status_code in (401, 403) or application_code in ("401", "403"):
        global_limiter.reject_access(response.status_code if response.status_code in (401, 403) else application_code)
        raise _AccessRejected(f"Catalog access rejected: HTTP {response.status_code}, application {application_code}")
    if response.status_code == 429 or application_code == "429":
        # Uber often sends HTTP 200 + data.code=429. A short local retry alone
        # can keep every worker throttled; pause all threads instead.
        seconds = min(120, 15 * (2 ** (attempt - 1)))
        kind = "HTTP 429" if response.status_code == 429 else "application 429"
        global_limiter.trigger_backoff(seconds, f"Catalog {kind}", retry_after=response_retry_after(response))
        raise _UpstreamRateLimit(f"Catalog {kind} (retry {attempt})")


def _subsections_for(base_data, section_uuid):
    """Read actual child UUIDs in sections OR aisles, never guessed filters."""
    candidates = [
        item for item in (base_data.get("sections") or [])
        if isinstance(item, dict) and item.get("uuid") == section_uuid
    ]
    aisles = base_data.get("aisles") or {}
    if isinstance(aisles, dict):
        for entries in aisles.values():
            if isinstance(entries, list):
                candidates.extend(
                    item for item in entries
                    if isinstance(item, dict)
                    and item.get("catalogSectionUUID") == section_uuid
                )
    # getStoreV1 may expose explicit child rosters in the scoped section map
    # even when its aisle/sections summaries omit those fields.
    section_map = base_data.get("catalogSectionsMap") or {}
    scoped = section_map.get(section_uuid) if isinstance(section_map, dict) else None
    if isinstance(scoped, dict):
        candidates.append(scoped)
    elif isinstance(scoped, list):
        candidates.extend(g for g in scoped if isinstance(g, dict))
    children = []
    for item in candidates:
        values = item.get("subsectionUuids") or []
        standard = ((item.get("payload") or {}).get("standardItemsPayload") or {})
        if isinstance(values, list) and isinstance(standard.get("subsectionUuids"), list):
            values = values + standard["subsectionUuids"]
        if not isinstance(values, list):
            continue
        for uuid in values:
            if (isinstance(uuid, str) and uuid
                    and uuid != section_uuid and uuid not in children):
                children.append(uuid)
    return children


def _native_subsections_from_catalog(raw_bodies, parent_uuid):
    """Read real native subsection UUIDs from already captured parent HTTP bodies.

    getStoreV1.sections can omit late categories even while aisles exposes them.
    In that case, getCatalogPresentationV2's actual product groups and items
    carry their native subsection UUIDs. Never invent or cache identifiers.
    Do not treat the parent UUID itself as a leaf: Uber can return an empty
    response for subsectionUuids=[parent] despite parent items existing.
    """
    ids = []
    seen = set()
    for body in raw_bodies:
        _, groups = _catalog_entries(body)
        for group in groups:
            if not isinstance(group, dict):
                continue
            standard = ((group.get("payload") or {}).get("standardItemsPayload") or {})
            items = standard.get("catalogItems") or []
            explicit = [group.get("subsectionUuid"), standard.get("subsectionUuid")]
            for owner in (group, standard):
                if isinstance(owner.get("subsectionUuids"), list):
                    explicit.extend(owner["subsectionUuids"])
            for item in items:
                if isinstance(item, dict):
                    explicit.append(item.get("subsectionUuid") or group.get("catalogSectionUUID"))
                    if isinstance(item.get("subsectionUuids"), list):
                        explicit.extend(item["subsectionUuids"])
            for native_id in explicit:
                if (isinstance(native_id, str) and native_id
                        and native_id != parent_uuid and native_id not in seen):
                    ids.append(native_id)
                    seen.add(native_id)
    return ids


def _catalog_skus(raw_bodies):
    skus = set()
    for body in raw_bodies:
        _, entries = _catalog_entries(body)
        for entry in entries:
            if not isinstance(entry, dict):
                continue
            items = (((entry.get("payload") or {})
                      .get("standardItemsPayload") or {}).get("catalogItems") or [])
            for item in items:
                if isinstance(item, dict):
                    sku = item.get("uuid") or item.get("itemUuid") or item.get("id")
                    if isinstance(sku, str) and sku:
                        skus.add(sku)
    return skus


def capture_catalog(session, store_uuid, base_data, root, headers, capture_response, store_attempt=1,
                    session_factory=None, section_workers=1, refresh_native_metadata=None,
                    section_indices=None, subsection_path=None, defer_children=None,
                    promote_store=None, deferred_roster=None, grouped_catalog=False, probe_first=False,
                    helper_submit=None):
    """Fetch every native category; split deep failing categories by real subsections.

    Uber's getCatalogPresentationV2 can return HTTP 200 + status=failure /
    data.code=500 at offset>1000. This is not a terminal page. Instead of
    dropping items or claiming completion, fetch each of its native subsections
    to a terminal page, and verify that all earlier parent UUIDs are retained.
    Never fabricate a category, response, or a completed status.
    """
    if type(section_workers) is not int or section_workers < 1:
        raise ValueError("section_workers must be positive")
    section_uuids = _section_ids(base_data)
    target_path = tuple(subsection_path or ())
    if target_path and (len(target_path)>7 or len(set(target_path))!=len(target_path)
                        or section_indices is None or len(section_indices)!=1):
        raise ValueError("Invalid native subsection path")
    deferred = None
    partial_reasons = set()
    paging = base_data.get("catalogSectionPagingInfo") or {}
    use_probe_first = (probe_first and section_indices is None and not target_path
                       and defer_children is None and promote_store is None)
    if not use_probe_first and paging.get("hasMore") is True:
        raise ValueError("Store reports additional category pages; category enumeration unverified")
    if not use_probe_first and not section_uuids:
        return {"catalog_responses": [], "catalog_complete": True,
                "catalog_section_count": 0, "catalog_sections_finished": 0,
                "catalog_section_reports": [], "catalog_item_occurrences": 0}

    # A child-only request does not contain its parent's UUID. Within this
    # store/session, reuse exactly the same native request partition. Never
    # cache across stores, sessions, batches or promotion rechecks.
    partition_cache = {}
    reused_partitions = 0
    cache_lock = threading.Lock()
    local_session = threading.local()
    access_rejected = threading.Event()

    def collect(section_index, section_uuid, subsection_uuid=None, stop_before_offset=None):
        nonlocal reused_partitions
        key = (("child", subsection_uuid) if subsection_uuid is not None
               else ("parent", section_uuid), stop_before_offset)
        with cache_lock:
            future = partition_cache.get(key)
            owner = future is None
            if owner:
                future = Future()
                partition_cache[key] = future
            else:
                reused_partitions += 1
        if owner:
            try:
                future.set_result(collect_uncached(section_index, section_uuid,
                                                   subsection_uuid, stop_before_offset))
            except BaseException as exc:
                future.set_exception(exc)
                raise
        return future.result()

    page_cache = {}

    def _fetch_catalog_page(active_session, section_index, section_uuid, subsection_uuid,
                            offset, page, use_collection_type):
        # Child-only filters ignore the parent UUID; reuse the exact response
        # within this capture even if a child is referenced by another aisle.
        if access_rejected.is_set():
            raise _AccessRejected("Catalog access rejected in another partition")
        key = (("child", subsection_uuid) if subsection_uuid is not None
               else ("section", section_uuid), offset, use_collection_type)
        with cache_lock:
            future = page_cache.get(key)
            owner = future is None
            if owner:
                future = Future()
                page_cache[key] = future
        if owner:
            try:
                result = _fetch_catalog_page_uncached(active_session, section_index,
                    section_uuid, subsection_uuid, offset, page, use_collection_type)
                future.set_result(result)
            except BaseException as exc:
                if isinstance(exc, _AccessRejected):
                    access_rejected.set()
                future.set_exception(exc)
                raise
        return future.result()

    def _fetch_catalog_page_uncached(active_session, section_index, section_uuid, subsection_uuid,
                                     offset, page, use_collection_type):
        # Live Uber API probes (2026-11-11) verified that
        # sectionUuids=[parent] + subsectionUuids=[child] can yield zero
        # items, whereas subsectionUuids=[child] alone returns real SKUs.
        # Never constrain a genuine child with its parent simultaneously.
        filters = {"storeUuid": store_uuid,
                   "sectionUuids": ([section_uuid] if subsection_uuid is None and section_uuid is not None else None),
                   "subsectionUuids": ([subsection_uuid] if subsection_uuid else None)}
        if use_collection_type:
            filters["sectionTypes"] = ["COLLECTION"]
        payload = {"sortAndFilters": None, "storeFilters": filters,
                   "pagingInfo": {"enabled": True, "offset": offset},
                   "source": "NV_L2_CATALOG"}
        body, data, n, relative = None, None, 0, None
        rate_retries = max(1, min(5, int(os.getenv("FOODRADAR_CATALOG_429_RETRIES", "5"))))
        for attempt in range(1, rate_retries + 1):
            try:
                if access_rejected.is_set():
                    raise _AccessRejected("Catalog access rejected in another partition")
                global_limiter.wait()
                if access_rejected.is_set():
                    raise _AccessRejected("Catalog access rejected in another partition")
                resp = active_session.post(CATALOG_API, json=payload,
                                    headers=headers, timeout=30)
                relative = (
                    f"catalog/{store_uuid}/store-attempt-{store_attempt:02d}-"
                    f"section-{section_index:03d}-{section_uuid}-"
                    f"sub-{subsection_uuid or 'none'}-"
                    f"page-{page:04d}-offset-{offset:06d}-"
                    f"attempt-{attempt:02d}-status-{resp.status_code}.body")
                capture_response(root, relative, resp)
                if resp.status_code != 200:
                    _check_rate_limit(resp, None, attempt)
                    raise ValueError(f"Catalog HTTP {resp.status_code}")
                body = resp.json()
                _check_rate_limit(resp, body, attempt)
                failure = body.get("data") if isinstance(body, dict) else None
                if (offset >= 1000 and isinstance(failure, dict)
                        and body.get("status") == "failure"
                        and str(failure.get("code") or "") == "500"):
                    if use_probe_first and section_uuid is None and subsection_uuid is None and attempt < 3:
                        raise ValueError("Catalog initial boundary application 500")
                    raise _DeepOffsetRejected(
                        f"Catalog {section_uuid}/{subsection_uuid} "
                        f"offset {offset}: native code 500")
                # Some native deep-offset failures provide no catalog and
                # encode 500 as a string. Preserve the response and try
                # verified native subsections instead of retrying a
                # deterministic malformed parent page multiple times.
                if (offset >= 1000 and isinstance(body, dict)
                        and body.get("status") == "failure"
                        and isinstance(failure, dict)
                        and "catalog" not in failure
                        and str(failure.get("code") or "") == "500"):
                    raise _DeepOffsetRejected(
                        f"Catalog {section_uuid}/{subsection_uuid} "
                        f"offset {offset}: native code {failure.get('code')} (deep-page failure)")
                if (isinstance(body, dict) and body.get("status") == "failure"
                        and isinstance(failure, dict)
                        and str(failure.get("code") or "") in ("502", "503")):
                    raise ValueError(f"Catalog application {failure.get('code')}")
                data, entries = _catalog_entries(body)
                global_limiter.record_success()
                n = _item_count(entries)
                if (section_uuid is not None and offset == 0 and page == 0 and n == 0
                        and not data["pagingInfo"]["hasMore"] and not use_collection_type):
                    filters["sectionTypes"] = ["COLLECTION"]
                    try:
                        global_limiter.wait()
                        if access_rejected.is_set():
                            raise _AccessRejected("Catalog access rejected in another partition")
                        alt = active_session.post(CATALOG_API, json=payload,
                                           headers=headers, timeout=30)
                        alt_relative = (
                            f"catalog/{store_uuid}/store-attempt-{store_attempt:02d}-"
                            f"section-{section_index:03d}-{section_uuid}-"
                            f"sub-{subsection_uuid or 'none'}-"
                            f"page-0000-offset-000000-collection-"
                            f"attempt-{attempt:02d}-status-{alt.status_code}.body")
                        capture_response(root, alt_relative, alt)
                        if alt.status_code == 200:
                            alt_body = alt.json()
                            _check_rate_limit(alt, alt_body, attempt)
                            alt_data, alt_entries = _catalog_entries(alt_body)
                            global_limiter.record_success()
                            if _item_count(alt_entries) > 0 or alt_data["pagingInfo"]["hasMore"]:
                                body, data, entries = alt_body, alt_data, alt_entries
                                relative, n = alt_relative, _item_count(alt_entries)
                                use_collection_type = True
                            else:
                                filters.pop("sectionTypes", None)
                        else:
                            _check_rate_limit(alt, None, attempt)
                            raise ValueError(f"Empty catalog alternative HTTP {alt.status_code}")
                    except (requests.RequestException, ValueError):
                        # A failed alternate request is not proof of an empty
                        # category. Restore the original query before retry.
                        filters.pop("sectionTypes", None)
                        raise
                record = {"path": relative, "section_uuid": section_uuid,
                          "subsection_uuid": subsection_uuid,
                          "section_index": section_index, "page": page,
                          "offset": offset, "item_count": n,
                          "request_payload": json.loads(json.dumps(payload))}
                return record, body, data, use_collection_type
            except _DeepOffsetRejected:
                # A verified deterministic error. Do not waste 3 identical retries.
                raise
            except (requests.RequestException, ValueError) as exc:
                # Keep normal transient errors at three tries, but give
                # rate-limited requests enough global cooldown to recover.
                retries = rate_retries if isinstance(exc, _UpstreamRateLimit) else 3
                if attempt >= retries:
                    raise RuntimeError(
                        f"Catalog {section_uuid}/{subsection_uuid}, "
                        f"page {page}, offset {offset} failed: {exc}") from exc
                if not isinstance(exc, _UpstreamRateLimit):
                    time.sleep(attempt)
        raise ValueError(f"Catalog {section_uuid}/{subsection_uuid} missing body")

    def collect_uncached(section_index, section_uuid, subsection_uuid=None, stop_before_offset=None):
        active_session = getattr(local_session, 'value', session)
        records, bodies, seen_offsets = [], [], set()
        offset, page, use_collection_type = 0, 0, False
        while True:
            # Never ask the upstream API for the known deep-offset boundary.
            # An unfinished partition is NOT complete until native children are
            # fetched to terminal pagination and audited against parent SKUs.
            if offset >= DEEP_OFFSET_BOUNDARY or (stop_before_offset is not None and offset >= stop_before_offset):
                return records, bodies, False
            if offset in seen_offsets:
                raise ValueError(f"Catalog loop at {section_uuid}/{subsection_uuid} {offset}")
            seen_offsets.add(offset)
            record, body, data, use_collection_type = _fetch_catalog_page(
                active_session, section_index, section_uuid, subsection_uuid,
                offset, page, use_collection_type)
            records.append(record)
            bodies.append(body)
            paging = data["pagingInfo"]
            page += 1
            if paging["hasMore"] is False:
                return records, bodies, True
            nxt = paging.get("offset")
            if not isinstance(nxt, int) or nxt <= offset:
                raise ValueError(
                    f"Catalog {section_uuid}/{subsection_uuid} stalled: {offset} -> {nxt}")
            offset = nxt

    # Keep every valid same-store metadata snapshot. Refresh only when a
    # deep partition needs more evidence; share the three-attempt budget.
    metadata_lock = threading.Lock()
    refreshed = []
    refresh_attempts = 0

    def metadata_children_union(section_uuid):
        with metadata_lock:
            return list(dict.fromkeys(
                child for native in [base_data, *refreshed]
                for child in _subsections_for(native, section_uuid)))

    def extra_children(section_uuid):
        nonlocal refresh_attempts
        if refresh_native_metadata is None:
            return []
        with metadata_lock:
            def known_children():
                return list(dict.fromkeys(
                    child for native in refreshed
                    for child in _subsections_for(native, section_uuid)))
            children = known_children()
            if children:
                return children
            while refresh_attempts < 3:
                refresh_attempts += 1
                try:
                    native = refresh_native_metadata()
                except (NativeMetadataUnavailable, requests.RequestException):
                    if not use_probe_first:
                        raise
                    continue
                except _AccessRejected:
                    access_rejected.set()
                    raise
                if (not isinstance(native, dict)
                        or native.get("storeUuid") not in (None, store_uuid)
                        or not isinstance(native.get("aisles") or {}, dict)
                        or not isinstance(native.get("sections") or [], list)
                        or not isinstance(native.get("catalogSectionPagingInfo") or {}, dict)):
                    if use_probe_first:
                        continue
                    raise ValueError("Invalid native metadata refresh")
                changed = set(_section_ids(native)) != set(section_uuids)
                incomplete = (native.get("catalogSectionPagingInfo") or {}).get("hasMore") is True
                if not use_probe_first and (changed or incomplete):
                    continue
                if changed:
                    partial_reasons.add("metadata_roster_union")
                if incomplete:
                    partial_reasons.add("metadata_roster_incomplete")
                refreshed.append(native)
                children = known_children()
                if children:
                    return children
            if not refreshed:
                if not use_probe_first:
                    raise RuntimeError("Refreshed native category roster changed; refusing mixed capture")
                partial_reasons.add("metadata_refresh_unavailable")
            return known_children()

    def probe_leaf_boundary(section_index, section_uuid, subsection_uuid, base_records, base_bodies):
        """Uber allows offset <= 1000 (inclusive); probe 1000 once on leaves before failing."""
        key = ("leaf_boundary", subsection_uuid or section_uuid)
        with cache_lock:
            future = partition_cache.get(key)
            owner = future is None
            if owner:
                future = Future()
                partition_cache[key] = future
        if owner:
            try:
                active_session = getattr(local_session, 'value', session)
                last = base_records[-1]
                use_collection = bool(
                    (last.get("request_payload") or {})
                    .get("storeFilters", {})
                    .get("sectionTypes") == ["COLLECTION"]
                )
                record, body, data, _ = _fetch_catalog_page(
                    active_session, section_index, section_uuid, subsection_uuid,
                    DEEP_OFFSET_BOUNDARY, len(base_records), use_collection)
                if data["pagingInfo"]["hasMore"] is False:
                    print("CATALOG_BOUNDARY_TERMINAL=" + json.dumps({
                        "store_uuid": store_uuid,
                        "section_uuid": subsection_uuid or section_uuid,
                        "offset": DEEP_OFFSET_BOUNDARY,
                        "items": record["item_count"],
                    }), flush=True)
                    future.set_result(([*base_records, record], [*base_bodies, body], True))
                elif use_probe_first:
                    future.set_result(([*base_records, record], [*base_bodies, body], False))
                else:
                    future.set_result(None)
            except BaseException as exc:
                future.set_exception(exc)
                raise
        return future.result()

    def assisted_map(fn, arguments):
        """Use unclaimed slots only; owner handles remaining work and drains
        every submitted future before Raw can be finalized or discarded."""
        args = list(arguments)
        if (not use_probe_first or helper_submit is None or session_factory is None
                or getattr(local_session, "value", None) is not None or len(args) < 2):
            return [fn(*a) for a in args]

        def help_one(a):
            with session_factory() as independent:
                local_session.value = independent
                try:
                    return fn(*a)
                finally:
                    del local_session.value

        results, pending = {}, {}
        error = None
        try:
            for i, a in enumerate(args):
                # The owning store thread always has work of its own; helpers
                # never recursively submit more work to this executor.
                future = helper_submit(help_one, a) if i + 1 < len(args) else None
                if future is None:
                    results[i] = fn(*a)
                else:
                    pending[i] = future
                for j in list(pending):
                    if pending[j].done():
                        results[j] = pending.pop(j).result()
        except BaseException as exc:
            error = exc
        finally:
            for i, future in pending.items():
                try:
                    results[i] = future.result()
                except BaseException as exc:
                    if error is None or isinstance(exc, _AccessRejected):
                        error = exc
        if error is not None:
            raise error
        return [results[i] for i in range(len(args))]

    def verified_partition(section_index, parent_uuid, subsection_uuid=None, visited=None):
        """Get all native pages without ever requesting offset >= 1000 on parents.

        Parent pages up to the boundary provide independent SKU coverage
        evidence. When the parent would cross the boundary, continue through
        *actual* native child UUIDs to terminal pages, preserving the parent
        preview as a validation set rather than substituting a partial menu.
        For genuine leaves with no child UUIDs, probe the inclusive boundary
        offset == 1000 once before refusing a partial menu.
        """
        nonlocal deferred
        visited = frozenset() if visited is None else visited
        current_uuid = subsection_uuid or parent_uuid
        if current_uuid in visited or len(visited) >= 8:
            raise RuntimeError(f"Catalog native subsection cycle at {current_uuid}")
        records, bodies, terminal = collect(
            section_index, parent_uuid, subsection_uuid,
            stop_before_offset=1000)
        if terminal:
            return records, bodies, "section" if subsection_uuid is None else "subsection", 0
        metadata_children = metadata_children_union(current_uuid) if use_probe_first else _subsections_for(base_data, current_uuid)
        item_children = _native_subsections_from_catalog(bodies, current_uuid)
        children = list(dict.fromkeys(metadata_children + item_children))
        source = ("getStoreV1_plus_catalog_native_item_subsections"
                  if metadata_children and set(item_children) - set(metadata_children)
                  else "getStoreV1_sections" if metadata_children
                  else "catalog_native_item_subsections")
        if not children:
            children = extra_children(current_uuid)
            if children:
                source = "getStoreV1_refreshed_native_sections"
        if not children:
            boundary = None
            if records and records[-1]["offset"] < DEEP_OFFSET_BOUNDARY:
                try:
                    boundary = probe_leaf_boundary(
                        section_index, parent_uuid, subsection_uuid, records, bodies)
                except _AccessRejected:
                    raise
                except _DeepOffsetRejected:
                    boundary = None
                except RuntimeError:
                    if use_probe_first:
                        raise
                    boundary = None
            if boundary is not None:
                leaf_records, leaf_bodies, terminal_boundary = boundary
                if not terminal_boundary:
                    partial_reasons.add("deep_offset_boundary")
                    return leaf_records, leaf_bodies, "partial_boundary_1000", 0
                mode = "section_boundary_1000" if subsection_uuid is None else "subsection_boundary_1000"
                return leaf_records, leaf_bodies, mode, 0
            if use_probe_first and records and _catalog_skus(bodies):
                partial_reasons.add("deep_offset_boundary")
                return records, bodies, "partial_before_boundary", 0
            raise RuntimeError(
                f"Catalog {current_uuid} reached deep-offset boundary; "
                "native subsection UUIDs unavailable, refusing partial menu")
        parent_skus = _catalog_skus(bodies)
        print("CATALOG_NATIVE_SUBSECTIONS=" + json.dumps({
            "store_uuid": store_uuid, "section_uuid": current_uuid,
            "source": source, "children": len(children),
            "known_parent_skus": len(parent_skus),
            "offset_1020_requested": False,
        }), flush=True)
        # Only a verified native roster may become new shared tasks. The
        # parent preview stays in this worker's immutable raw artifact.
        if defer_children is not None:
            children = sorted(set(children))
            if any(c in visited or c == current_uuid for c in children):
                raise ValueError("Cyclic native child roster")
            defer_children(children)
            deferred = {"children":children,"preview_responses":records}
            return records,bodies,"deferred_children",len(children)
        if promote_store is not None and subsection_uuid is None and len(children)>=2:
            return records,bodies,"promote_store",len(children)
        child_records, child_bodies = [], []
        child_args = [(section_index, parent_uuid, child, visited | {current_uuid})
                      for child in children]
        for cr, cb, _, _ in assisted_map(verified_partition, child_args):
            child_records.extend(cr)
            child_bodies.extend(cb)
        child_skus = _catalog_skus(child_bodies)
        missing = parent_skus - child_skus
        if missing:
            if not use_probe_first:
                raise RuntimeError(
                    f"Subsections for {current_uuid} omitted {len(missing)} "
                    f"previously seen native parent SKUs; refusing partial menu")
            partial_reasons.add("parent_sku_union")
            child_records = records + child_records
            child_bodies = bodies + child_bodies
        if not child_records:
            raise RuntimeError(f"Catalog {current_uuid} has no verified child pages")
        print("CATALOG_SUBSECTION_RECOVERY=" + json.dumps({
            "store_uuid": store_uuid, "section_uuid": current_uuid,
            "subsections": len(children),
            "child_pages": len(child_records),
            "child_unique_skus": len(child_skus),
            "parent_observed_skus": len(parent_skus),
            "parent_missing_from_children": len(missing),
            "avoided_offset": 1020,
            "mode": "native_children_before_deep_offset",
            "child_uuid_source": source,
        }), flush=True)
        return child_records, child_bodies, "native_children_before_deep_offset", len(children)

    def try_group(pairs_to_group):
        """One original HTTP body; only accept explicit terminal coverage.
        
        Unknown category ownership, missing/empty groups, ambiguous SKU IDs
        or additional pages all fall back to the established single-section
        path. This feature remains opt-in until live equivalence is verified.
        """
        requested = [section for _, section in pairs_to_group]
        payload = {"sortAndFilters": None, "storeFilters": {
            "storeUuid": store_uuid, "sectionUuids": requested, "subsectionUuids": None},
            "pagingInfo": {"enabled": True, "offset": 0}, "source": "NV_L2_CATALOG"}
        first, last = pairs_to_group[0][0], pairs_to_group[-1][0]
        try:
            global_limiter.wait()
            resp = session.post(CATALOG_API, json=payload, headers=headers, timeout=30)
            relative = (f"catalog/{store_uuid}/store-attempt-{store_attempt:02d}-"
                        f"group-{first:03d}-{last:03d}-offset-000000-status-{resp.status_code}.body")
            capture_response(root, relative, resp)
            _check_rate_limit(resp, None, 1)
            if resp.status_code != 200:
                return {}
            body = resp.json()
            _check_rate_limit(resp, body, 1)
            data, entries = _catalog_entries(body)
            global_limiter.record_success()
            if data["pagingInfo"]["hasMore"]:
                return {}
            scoped = {sid: [] for sid in requested}
            for entry in entries:
                if not isinstance(entry, dict):
                    return {}
                section = entry.get("catalogSectionUUID") or entry.get("sectionUuid")
                standard = (entry.get("payload") or {}).get("standardItemsPayload") or {}
                items = standard.get("catalogItems") or []
                if not isinstance(items, list):
                    return {}
                if not items:
                    continue
                if section not in scoped or any(not isinstance(item, dict) or
                        not (item.get("uuid") or item.get("itemUuid") or item.get("id")) for item in items):
                    return {}
                scoped[section].append(entry)
            if any(not groups for groups in scoped.values()):
                return {}
            bodies = {sid: {"status":"success","data":{"catalog":groups,
                "pagingInfo":data["pagingInfo"]}} for sid,groups in scoped.items()}
            # Require any visible native preview SKUs to remain present.
            for sid in requested:
                preview = (base_data.get("catalogSectionsMap") or {}).get(sid, [])
                if isinstance(preview, dict):
                    preview = [preview]
                if isinstance(preview, list):
                    known = _catalog_skus([{"data":{"catalog":preview,"pagingInfo":{"hasMore":False}}}])
                    if not known <= _catalog_skus([bodies[sid]]):
                        return {}
            record = {"path": relative, "section_uuid": requested[0],
                      "section_uuids": requested, "subsection_uuid": None,
                      "section_index": first, "page": 0, "offset": 0,
                      "item_count": _item_count(entries), "request_payload": payload}
            return {sid: ([record], [bodies[sid]], "grouped_terminal", 0) for sid in requested}
        except (requests.RequestException, ValueError):
            # Rate limit state is shared; fallback still honors Retry-After.
            return {}

    def capture_probe_first():
        """Bounded whole-store -> native section -> native child capture.

        A successful empty boundary response is the configured routing rule,
        not an independent inventory guarantee. Save original HTTP bodies
        including probes, and report a bounded (not terminal) empty boundary.
        """
        responses, reports, seen_paths, unique = [], [], set(), set()
        bounded_keys = set()

        # This routing probe is exclusively for the entire store.
        # Categories retain their original pagination and subdivision.
        whole = _fetch_catalog_page(
            session, 0, None, None, DEEP_OFFSET_BOUNDARY, 0, False)

        def scan(index, section, child, probe, allow_partial=False):
            records, bodies = [], []
            offset, page, collection = 0, 0, False
            while True:
                if offset == DEEP_OFFSET_BOUNDARY and not collection:
                    record, body, data, _ = probe
                else:
                    record, body, data, collection = _fetch_catalog_page(
                        session, index, section, child, offset, page, collection)
                records.append(record)
                bodies.append(body)
                p = data["pagingInfo"]
                if p["hasMore"] is False:
                    return records, bodies
                nxt = p.get("offset")
                if not isinstance(nxt, int) or nxt <= offset:
                    raise ValueError("Catalog paging stalled")
                if nxt > DEEP_OFFSET_BOUNDARY:
                    if collection:
                        # The initial probe used a different filter: do not
                        # infer this collection's coverage from that response.
                        raise ValueError("Collection paging exceeds verified boundary")
                    boundary_record, boundary_body, boundary_data, _ = probe
                    if boundary_record["item_count"] != 0:
                        if not allow_partial:
                            raise ValueError("Nonempty catalog boundary cannot terminate scan")
                        if offset < DEEP_OFFSET_BOUNDARY:
                            records.append(boundary_record)
                            bodies.append(boundary_body)
                        partial_reasons.add("deep_offset_boundary")
                        return records, bodies
                    # The normal page chain reached the limit, and the original
                    # direct offset=1000 response was empty. Never request >1000.
                    if offset < DEEP_OFFSET_BOUNDARY:
                        records.append(boundary_record)
                        bodies.append(boundary_body)
                    if boundary_data["pagingInfo"]["hasMore"]:
                        records[-1] = dict(records[-1], boundary_empty=True)
                        bounded_keys.add((section, child))
                    return records, bodies
                offset = nxt
                page += 1

        def walk(index, section):
            # A store-level boundary says nothing about the completeness of
            # individual child rosters. In the live Watsons comparison, V1
            # plus a parent boundary omitted 65 distinct products. Until a
            # complete native roster is established, use the verified legacy
            # discovery path for the large store, without any parent probes.
            return verified_partition(index, section)

        def add(index, section, records, bodies, mode, children):
            skus = _catalog_skus(bodies)
            unique.update(skus)
            for record in records:
                if record["path"] not in seen_paths:
                    seen_paths.add(record["path"])
                    responses.append(record)
            bounded = any(r.get("boundary_empty") for r in records)
            partial_scope = mode.startswith("partial_") or bool(partial_reasons)
            reports.append({
                "section_uuid": section, "pages": len(records),
                "item_occurrences": sum(r["item_count"] for r in records),
                "unique_skus": len(skus), "mode": mode, "subsections": children,
                "coverage_evidence": ("partial_observed_skus" if partial_scope else "empty_boundary_bounded_scan" if bounded else
                                      "observed_parent_subset_and_terminal_children" if children else
                                      "terminal_pagination"),
                "terminal_has_more": bounded,
            })

        # Drain newly observed native scopes once, including children of
        # roots that were already scanned before a metadata refresh.
        processed_roots = set()
        processed_children = set()
        next_index = 0

        def add_roots(roots):
            nonlocal next_index
            pairs = [(next_index + i, section) for i, section in enumerate(roots)]
            next_index += len(pairs)
            for (index, section), (records, bodies, mode, children) in zip(
                    pairs, assisted_map(walk, pairs)):
                add(index, section, records, bodies, mode, children)
                processed_roots.add(section)

        def drain_metadata_union():
            nonlocal next_index
            while True:
                with metadata_lock:
                    snapshots = list(refreshed)
                if not snapshots:
                    return
                roots = list(dict.fromkeys(
                    section for native in [base_data, *snapshots]
                    for section in _section_ids(native)))
                pending = [section for section in roots if section not in processed_roots]
                if pending:
                    add_roots(pending)
                    continue
                fetched_children = {r["subsection_uuid"] for r in responses if r.get("subsection_uuid")}
                parents = list(dict.fromkeys(roots + sorted(fetched_children)))
                todo = {}
                for parent in parents:
                    original = set(_subsections_for(base_data, parent))
                    for native in snapshots:
                        for child in _subsections_for(native, parent):
                            if child not in original and child not in fetched_children and child not in processed_children:
                                todo.setdefault(child, parent)
                if not todo:
                    return
                for child, parent in todo.items():
                    processed_children.add(child)
                    records, bodies, mode, children = verified_partition(next_index, parent, child, frozenset({parent}))
                    add(next_index, child, records, bodies, mode, children)
                    next_index += 1

        if whole[0]["item_count"] == 0:
            records, bodies = scan(0, None, None, whole)
            add(0, None, records, bodies, "whole_store", 0)
        elif paging.get("hasMore") is True or not section_uuids:
            partial_reasons.add("metadata_roster_incomplete")
            records, bodies = scan(0, None, None, whole, allow_partial=True)
            add(0, None, records, bodies, "partial_whole_store_roster_fallback", 0)
            if not _catalog_skus([whole[1]]) <= unique:
                partial_reasons.add("whole_store_sku_union")
                add(0, None, [whole[0]], [whole[1]], "partial_whole_store_union", 0)
        else:
            add_roots(section_uuids)
            drain_metadata_union()
            missing = _catalog_skus([whole[1]]) - unique
            if missing:
                # V1's aisle roster sometimes misses native children. A whole-
                # store boundary item can supply its actual explicit child UUID.
                # Fetch those scopes to completion, never treat the probe itself
                # as a complete menu or invent a category from a SKU.
                _, groups = _catalog_entries(whole[1])
                recovery = {}
                for group in groups:
                    if not isinstance(group, dict):
                        continue
                    standard = ((group.get("payload") or {}).get("standardItemsPayload") or {})
                    for item in standard.get("catalogItems") or []:
                        if not isinstance(item, dict):
                            continue
                        sku = item.get("uuid") or item.get("itemUuid") or item.get("id")
                        if sku not in missing:
                            continue
                        child = item.get("subsectionUuid") or group.get("subsectionUuid") or standard.get("subsectionUuid")
                        if isinstance(child, str) and child and child not in section_uuids:
                            recovery.setdefault(child, set()).add(sku)
                for i, (child, skus) in enumerate(recovery.items(), next_index):
                    if skus <= unique:
                        continue
                    records, bodies, mode, children = verified_partition(i, None, child)
                    add(i, child, records, bodies, mode, children)
                    next_index = max(next_index, i + 1)
                drain_metadata_union()
                if not missing <= unique:
                    partial_reasons.add("whole_store_sku_union")
                    add(0, None, [whole[0]], [whole[1]], "partial_whole_store_union", 0)
                print("CATALOG_BOUNDARY_NATIVE_RECOVERY=" + json.dumps({
                    "store_uuid": store_uuid, "recovered_skus": len(missing),
                    "candidate_children": len(recovery),
                }), flush=True)
        # A successful empty V2 must not erase an existing V1 menu. Keep all
        # HTTP evidence in Raw; only send product-bearing captures to ETL
        # when at least one V2 product exists.
        if not unique:
            if partial_reasons:
                raise ValueError("Partial catalog has no verified product SKUs")
            responses = []
        print("CATALOG_BOUNDARY_FIRST=" + json.dumps({
            "store_uuid": store_uuid, "whole_probe_items": whole[0]["item_count"],
            "sections": len(reports), "bounded_scopes": len(bounded_keys),
            "unique_skus": len(unique), "probes": 1,
        }), flush=True)
        return {
            "catalog_responses": responses, "catalog_complete": not partial_reasons,
            **({"catalog_partial": True, "catalog_partial_reasons": sorted(partial_reasons)} if partial_reasons else {}),
            "catalog_section_count": len(reports),
            "catalog_sections_finished": len(reports),
            "catalog_section_reports": reports,
            "catalog_unique_skus": len(unique),
            "catalog_reused_partitions": reused_partitions,
            "catalog_independent_inventory_verified": False,
            "catalog_item_occurrences": sum(r["item_count"] for r in responses),
        }

    if use_probe_first:
        return capture_probe_first()

    responses, section_reports = [], []
    response_paths, unique_skus = set(), set()
    def capture_section(pair):
        index, section = pair
        if target_path:
            if section in target_path:
                raise ValueError("Native subsection path includes its root")
            return verified_partition(index,section,target_path[-1],
                                      frozenset((section,)+target_path[:-1]))
        if session_factory is None or section_workers <= 1 or defer_children is not None or promote_store is not None:
            return verified_partition(index, section)
        with session_factory() as independent:
            local_session.value = independent
            try:
                return verified_partition(index, section)
            finally:
                del local_session.value

    pairs = list(enumerate(section_uuids))
    if section_indices is not None:
        wanted = set(section_indices)
        if not wanted or not wanted <= set(range(len(pairs))):
            raise ValueError("Invalid native category indices")
        pairs = [p for p in pairs if p[0] in wanted]
    grouped_partitions = {}
    if (grouped_catalog and not target_path and defer_children is None and promote_store is None
            and section_indices is None and section_workers == 1):
        # Child UUIDs do not imply a large category. Accept a grouped request
        # only when its real response proves terminal coverage of every category.
        eligible = pairs
        for start in range(0, len(eligible), 4):
            candidates = eligible[start:start+4]
            if len(candidates) < 2:
                continue
            verified = try_group(candidates)
            if not verified:
                break  # unsupported or large group: avoid repeated extra probes for this store
            grouped_partitions.update(verified)
    # Different native sections can overlap network wait, never bypass shared
    # request pacing, and each pagination chain remains strictly sequential.
    if (session_factory is not None and section_workers > 1 and len(pairs) > 1
            and promote_store is None and defer_children is None and not target_path):
        with ThreadPoolExecutor(max_workers=min(section_workers, len(pairs))) as executor:
            partitions = list(executor.map(capture_section, pairs))
    else:
        partitions = []
        for i, pair in enumerate(pairs):
            part = grouped_partitions.get(pair[1]) or capture_section(pair)
            if part[2] == "promote_store":
                deferred_roster = [s for _,s in pairs[i:]]
                promote_store(deferred_roster)
                pairs = pairs[:i]
                break
            if part[2] == "deferred_children":
                return {"catalog_responses":[], "catalog_complete":False,
                        "catalog_section_count":1, "catalog_sections_finished":0,
                        "catalog_item_occurrences":0, "catalog_deferred_children":deferred}
            partitions.append(part)
    for (section_index, section_uuid), (records, bodies, mode, children_count) in zip(pairs, partitions):
        for record in records:
            if record["path"] not in response_paths:
                responses.append(record)
                response_paths.add(record["path"])
        section_skus = _catalog_skus(bodies)
        unique_skus.update(section_skus)
        section_reports.append({
            "section_uuid": section_uuid,
            "pages": len(records),
            "item_occurrences": (sum(_item_count(_catalog_entries(b)[1]) for b in bodies)
                                 if mode == "grouped_terminal" else sum(x["item_count"] for x in records)),
            "unique_skus": len(section_skus),
            "coverage_evidence": ("observed_parent_subset_and_terminal_children"
                                  if children_count else "terminal_pagination"),
            "mode": mode,
            "subsections": children_count,
            "terminal_has_more": False})
    if len(section_reports) != len(pairs):
        raise ValueError("Not all catalog sections reached terminal pages")
    if deferred_roster is not None:
        if (set(deferred_roster) & {r["section_uuid"] for r in section_reports}
                or set(deferred_roster) | {r["section_uuid"] for r in section_reports} != set(section_uuids)):
            raise ValueError("Invalid deferred store coverage")
        return {"catalog_responses":[], "catalog_complete":False,
                "catalog_section_count":len(section_uuids),
                "catalog_sections_finished":len(section_reports),
                "catalog_item_occurrences":0, "catalog_deferred":True,
                "catalog_full_sections":section_uuids,
                "catalog_local_responses":responses,"catalog_local_reports":section_reports}
    return {
        "catalog_responses": responses,
        "catalog_complete": True,
        "catalog_section_count": len(pairs),
        "catalog_sections_finished": len(section_reports),
        "catalog_section_reports": section_reports,
        "catalog_unique_skus": len(unique_skus),
        "catalog_reused_partitions": reused_partitions,
        # Terminal pagination and observed parent coverage do not prove
        # completeness against an independent upstream inventory.
        "catalog_independent_inventory_verified": False,
        "catalog_item_occurrences": sum(x["item_count"] for x in responses),
    }


class EmptyCatalogPagesError(ValueError):
    """Verified Raw pages contain no products; preserve the previous store menu."""


def merge_catalog_pages(native, raw_bodies):
    """Create an in-memory normalized view from separately archived HTTP page bodies.

    Original getStoreV1 and getCatalogPresentationV2 bodies remain byte-for-byte
    preserved in Hugging Face Raw. The ETL view is *not* written back into Raw.
    """
    if not raw_bodies:
        return native
    groups = []
    for page in raw_bodies:
        data, entries = _catalog_entries(page)
        for entry in entries:
            if not isinstance(entry, dict):
                continue
            payload = entry.get("payload") or {}
            standard = payload.get("standardItemsPayload") or {}
            items = standard.get("catalogItems") or []
            if not isinstance(items, list) or not items:
                continue
            groups.append(entry)
    if not groups:
        raise EmptyCatalogPagesError("Catalog pages yielded no products; cannot erase a menu")
    native = dict(native)
    original = native.get("catalogSectionsMap") or {}
    # Prefer the category API's complete, priced items. Keep original sections
    # too, because curated or featured items may not exist in regular aisles.
    native["catalogSectionsMap"] = {"v2_catalog": groups, **original}
    return native
