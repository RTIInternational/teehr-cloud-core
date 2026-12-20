"""A job's pod: ``python -m src.jobs run <job id>`` (ADR-0014).

Reads its grant from ``JOB_GRANT`` and the control plane's address from
``CONTROL_PLANE_INTERNAL_URL``; does the job as its caller; reports the outcome.
Exits 0 once the outcome is reported (a failed load or run included), 1 if it
can't be.
"""

import logging
import os
import sys
import traceback

import httpx

from src.jobs.drain import drain
from src.jobs.load import GrantClient, LoadFailed, load_upload
from src.jobs.logship import ship_logs
from src.jobs.run import run_evaluation, work_shards
from src.jobs.tiles import build_tiles

log = logging.getLogger("src.jobs")


def run(job_id: str) -> int:
    client = GrantClient(
        os.environ["CONTROL_PLANE_INTERNAL_URL"], os.environ["JOB_GRANT"]
    )
    task = client.task()
    index = int(os.environ.get("JOB_COMPLETION_INDEX") or 0)
    # What the job logs is kept with it too (GET .../runs/{id}/logs).
    shipped = ship_logs(client, os.environ.get("HOSTNAME"))
    if task["kind"] in ("run", "mean_areal") and index > 0:
        # Another pod (ADR-0017): work the job's shards; pod 0 reports the job.
        log.info("job %s: pod %d works the job's shards", job_id, index)
        try:
            if task["kind"] == "run":
                work_shards(client, task)
            else:
                from src.jobs.mean_areal import work_segments

                work_segments(client, task)
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code != 401:
                raise
            log.info("the run has ended")  # its grant stopped working
        finally:
            shipped.close()
        return 0
    log.info("job %s: %s in %s", job_id, task["kind"], task["project"])
    try:
        if task["kind"] == "upload":
            result = load_upload(client, task)
        elif task["kind"] == "run":
            result = run_evaluation(client, task)
        elif task["kind"] == "tiles":
            result = build_tiles(client, task)
        # Gridded jobs' modules need the gridded image's packages (pandas,
        # teehr-icechunk), so only that image imports them.
        elif task["kind"] == "weights":
            from src.jobs.weights import build_weights

            result = build_weights(client, task)
        elif task["kind"] == "mean_areal":
            from src.jobs.mean_areal import mean_areal

            result = mean_areal(client, task)
        elif task["kind"] == "drain":
            # Its last ask ends it (src/drain.py): its logs go before each ask, and
            # the finish below is refused, harmlessly.
            result = drain(client, task, shipped.flush)
        else:
            raise LoadFailed([f"unknown job kind '{task['kind']}'"])
    except LoadFailed as exc:
        log.warning("job %s failed: %s", job_id, exc)
        shipped.close()  # before the outcome: the grant stops working then
        client.finish("failed", problems=exc.problems, error=str(exc)[:10_000])
        return 0
    except Exception as exc:  # report anything unexpected, with its traceback
        log.exception("job %s failed", job_id)
        shipped.close()
        client.finish("failed", error=f"{type(exc).__name__}: {exc}"[:10_000])
        return 0
    log.info("job %s succeeded: %s", job_id, _brief(result))
    shipped.close()
    client.finish("succeeded", result=result)
    return 0


def _brief(result: dict) -> dict:
    """The result, without its per-table read counts (long; they're in the run)."""
    return {k: v for k, v in result.items() if k != "reads"}


def main(argv: list[str]) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    # httpx logs request URLs, and the staged file's URL carries a signature.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    if len(argv) != 3 or argv[1] != "run":
        print("usage: python -m src.jobs run <job id>", file=sys.stderr)
        return 2
    try:
        return run(argv[2])
    except Exception:
        traceback.print_exc()
        return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
