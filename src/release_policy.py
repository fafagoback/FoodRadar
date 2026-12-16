"""One store-failure budget shared by capture, Raw replay and recovery."""
MAX_FAILURE_PERCENT = 5


def failure_budget_allows(failed: int, total: int) -> bool:
    if type(total) is not int or type(failed) is not int or total <= 0 or not 0 <= failed <= total:
        raise ValueError("Invalid store failure counts")
    return failed * 100 <= total * MAX_FAILURE_PERCENT


def require_failure_budget(failed: int, total: int):
    if not failure_budget_allows(failed, total):
        raise ValueError(f"Total store failure rate exceeds 5%: {failed}/{total} ({100*failed/total:.4f}%)")


def check_scope_budget(scope, scheduled, failed, partial):
    discovered = scope["discovered"]
    if (scheduled + len(set(scope["excluded"])) != discovered or
            len(set(scope["excluded"])) != len(scope["excluded"]) or
            failed + partial > scheduled):
        raise ValueError("Invalid scoped capture counts")
    require_failure_budget(failed, scheduled)
    if not failure_budget_allows(partial, discovered):
        raise ValueError(f"Incomplete catalog rate exceeds 5% of discovery: {partial}/{discovered}")


def validate_partial_manifest(meta, *, enforce_budget=True):
    stores = meta.get("stores")
    if not isinstance(stores, list):
        raise ValueError("Missing per-store Raw records for partial replay")
    passed = [s for s in stores if s.get("success") is True]
    failed = [s for s in stores if s.get("success") is not True]
    ids = [s.get("store_uuid") for s in stores]
    if (not passed or not failed or not all(ids) or len(set(ids)) != len(ids)
            or meta.get("feed_pages", 0) < 1
            or meta.get("successful_store_count") != len(passed)
            or meta.get("failed_store_count") != len(failed)
            or meta.get("failed_store_uuids") != [s.get("store_uuid") for s in failed]):
        raise ValueError("Partially verified Raw manifest store count mismatch")
    if enforce_budget:
        require_failure_budget(len(failed), len(stores))
    return passed, failed


def finalized_crawl_failures(state):
    """Only explicitly terminal failed stores may be excluded from a verified batch."""
    tasks = set(state["tasks"])
    completed = set(state["completed"])
    failed = state.get("terminal_failed", {})
    if (not isinstance(failed, dict) or completed & set(failed)
            or set(state["pending"]) != set(failed)
            or state["leased"] or state.get("local_done") or state.get("catalog_groups")
            or completed | set(failed) != tasks):
        raise ValueError("Task pool not fully finalized as whole stores")
    require_failure_budget(len(failed), len(tasks))
    return failed


def finished_matrix_failures(state):
    """After all crawl jobs stop, account for every uncommitted store.

    Only durably finalized artifacts are eligible for success. Pending,
    leased and local-only rows are failures, not another crawl wave.
    The merger verifies HTTP results and enforces the existing 95% gate.
    """
    tasks = set(state["tasks"])
    completed = set(state["completed"])
    pending = set(state["pending"])
    leased = set(state["leased"])
    local = set(state.get("local_done", {}))
    terminal = state.get("terminal_failed", {})
    groups = (completed, pending, leased, local)
    if (not isinstance(terminal, dict) or not set(terminal) <= pending
            or state.get("catalog_groups") or set.union(*groups) != tasks
            or sum(map(len, groups)) != len(tasks)):
        raise ValueError("Invalid whole-store task roster at end of crawl matrix")
    failed = dict(terminal)
    for status, members in (("pending", pending), ("running", leased), ("local_done", local)):
        for sid in members - set(failed):
            row = state.get("leased" if status == "running" else "local_done", {}).get(sid, {}) if status != "pending" else {}
            failed[sid] = {"reason": "Crawl matrix ended without durable artifact: " + status,
                           "attempt": int(row.get("attempt", 0))}
    return failed
