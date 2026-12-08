"""A project's drain (src/drain.py, ADR-0027): the work its writes lead to.

The control plane hands out pending datasets once their writes settle; for each, the
job refreshes a timeseries' series inventory (teehr-core, from the months that changed
since the last refresh) or builds a layer's vector tiles (as a load does), then says
it's done. It asks again until nothing is pending, when the control plane ends it. A
dataset whose work fails is left pending (for the next write's drain) and skipped.
"""

import logging
import time
from collections.abc import Callable

from teehr_core.warehouse.inventory import refresh_inventory

from src.jobs.grant import GrantClient, LoadFailed
from src.jobs.tiles import build_archive
from src.jobs.writes import open_tables

log = logging.getLogger(__name__)

#: The longest a drain sleeps between asks (the control plane says how long to wait).
MAX_WAIT = 300


def drain(
    client: GrantClient,
    task: dict,
    before_ask: Callable[[], None] | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> dict:
    """Follow up the project's pending datasets until none are left; returns what was
    done and what failed. ``before_ask`` runs before each ask (the last one ends the
    job: e.g. send its logs first)."""
    project = task["project"]
    done: dict[str, dict] = {}
    failed: dict[str, str] = {}
    while True:
        if before_ask is not None:
            before_ask()
        work = client.drain_next(sorted(failed))
        if work.get("done"):
            log.info("drained %s: %d done, %d failed", project, len(done), len(failed))
            return {"done": done, "failed": failed}
        if "wait" in work:
            seconds = min(float(work["wait"]), MAX_WAIT)
            log.info("waiting %.0fs for writes to settle", seconds)
            sleep(seconds)
            continue
        for item in work["datasets"]:
            name = item["name"]
            try:
                if item["work"] == "inventory":
                    done[name] = refresh(client, task, name)
                else:
                    done[name] = tiles(client, task, name)
            except Exception as exc:  # noqa: BLE001 - left pending; the rest go on
                log.warning("%s: %s failed: %s", name, item["work"], exc)
                failed[name] = f"{type(exc).__name__}: {exc}"[:2000]
                continue
            client.drain_done(name, item["pending_at"])


def refresh(client: GrantClient, task: dict, name: str) -> dict:
    """Bring the timeseries ``name``'s inventory up to date (making it first, for a
    timeseries registered before inventories were)."""
    project = task["project"]
    resp = client.api("PUT", f"/projects/{project}/datasets/{name}/inventory")
    if resp.is_error:
        raise LoadFailed([f"no inventory for {name} (HTTP {resp.status_code})"])
    inventory = resp.json()["name"]
    cat = open_tables(task).catalog(lambda: client.token())
    result = refresh_inventory(
        cat.load_table((project, name)),
        cat.load_table((project, inventory)),
        producer=f"drain:{task['job']}",
        # Fresh storage credentials (and metadata for the commit) on a long first build.
        reload=lambda table: cat.load_table(table.name()),
    )
    summary = {"inventory": inventory, "refreshed": result.refreshed,
               "months": len(result.months), "full": result.full}  # fmt: skip
    log.info("%s: %s", name, summary)
    return summary


def tiles(client: GrantClient, task: dict, name: str) -> dict:
    """Build the layer ``name``'s tiles, recorded as a build like any other."""
    started = client.start_tiles(name)
    try:
        result = build_archive(client, task, started["layer"], started["upload_url"])
    except Exception as exc:
        client.finish_tiles(started["id"], "failed", error=str(exc)[:2000])
        raise
    client.finish_tiles(started["id"], "succeeded", result=result)
    return {"tiles": started["id"], "features": result["features"],
            "bytes": result["bytes"]}  # fmt: skip
