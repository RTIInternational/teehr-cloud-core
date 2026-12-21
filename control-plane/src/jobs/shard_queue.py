"""A job's shard queue, from its pods (ADR-0017; the control plane keeps it,
``src/shards.py``): pod 0 queues the plan and shards, then every pod claims and works
shards, with a heartbeat, until none are left. Any job kind that fans out uses it."""

import logging
import os
import threading
import time

import httpx

from src.jobs.grant import GrantClient, LoadFailed

log = logging.getLogger("src.jobs")

#: Seconds between a shard's heartbeats, and between claims while other pods hold
#: the last shards.
HEARTBEAT_SECONDS = float(os.environ.get("SHARD_HEARTBEAT_SECONDS") or 30)
POLL_SECONDS = 5.0


class _Heartbeat:
    """Tells the control plane a shard's attempt is alive, every few seconds, on a
    thread; ``lost`` once it says another pod has the shard."""

    def __init__(self, client: GrantClient, index: int, attempt: int):
        self.client, self.index, self.attempt = client, index, attempt
        self.lost = False
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._beat, daemon=True)

    def _beat(self) -> None:
        while not self._stop.wait(HEARTBEAT_SECONDS):
            try:
                self.client._grant("POST", f"shards/{self.index}/heartbeat",
                                   json={"attempt": self.attempt})  # fmt: skip
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code == 409:
                    self.lost = True
                    return
            except Exception:  # noqa: BLE001 - the next beat tries again
                pass

    def __enter__(self) -> "_Heartbeat":
        self._thread.start()
        return self

    def __exit__(self, *exc) -> None:
        self._stop.set()
        self._thread.join()


def brief(exc: Exception) -> str:
    """An error, short enough to keep with a shard."""
    if isinstance(exc, LoadFailed):
        return "; ".join(exc.problems)[:10_000]
    return f"{type(exc).__name__}: {exc}"[:10_000]


class ShardQueue:
    """The job's shard queue, through the job grant. A job kind may say how a
    failure is kept (:meth:`failure`) and what pod 0 raises for it (:meth:`failed`)."""

    def __init__(self, client: GrantClient, worker: str | None = None):
        self.client = client
        self.worker = worker or os.environ.get("HOSTNAME") or "pod-0"

    def put(self, plan: dict, shards: list) -> None:
        body = {"plan": plan, "shards": [list(s) if s is not None else None
                                         for s in shards]}  # fmt: skip
        self.client._grant("PUT", "shards", json=body)

    def work(self, work) -> None:
        """Claim and run shards until none are left (others may still be running):
        ``work(index, attempt, keys)`` works one and returns what it wrote, and
        ``work.outputs.drop(out)`` removes that once another pod holds the shard."""
        while True:
            got = self.client._grant(
                "POST", "shards/claim", json={"worker": self.worker}
            ).json()
            shard = got["shard"]
            if shard is None:
                if got["settled"]:
                    return
                time.sleep(POLL_SECONDS)
                continue
            index, attempt = shard["index"], shard["attempt"]
            beat = _Heartbeat(self.client, index, attempt)
            try:
                with beat:
                    out = work(index, attempt, shard["keys"])
            except Exception as exc:  # noqa: BLE001 - kept with the shard
                error, retry = self.failure(index, attempt, exc)
                self._fail(index, attempt, error, retry)
                continue
            if beat.lost or not self._done(index, attempt, out):
                work.outputs.drop(out)  # another pod has the shard now

    def failure(self, index: int, attempt: int, exc: Exception) -> tuple[str, bool]:
        """A failed shard's error, and whether it's tried again (up to its limit)."""
        log.warning("shard %d (try %d) failed: %s", index, attempt, exc)
        return brief(exc), True

    def failed(self, index: int, error: str) -> Exception:
        """What pod 0 raises for a shard that failed for good."""
        return LoadFailed([f"shard {index}: {error}"])

    def _done(self, index: int, attempt: int, out: dict) -> bool:
        try:
            self.client._grant("POST", f"shards/{index}/done",
                               json={"attempt": attempt, "outputs": out})  # fmt: skip
            return True
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code == 409:
                return False
            raise

    def _fail(self, index: int, attempt: int, error: str, retry: bool) -> None:
        try:
            self.client._grant("POST", f"shards/{index}/fail",
                               json={"attempt": attempt, "error": error,
                                     "retry": retry})  # fmt: skip
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code != 409:
                raise

    def outputs(self) -> list[dict]:
        """What every shard wrote, in order (pod 0, once they're all settled)."""
        summary = self.client._grant("GET", "shards").json()
        if summary["failed"]:
            first = summary["failed"][0]
            raise self.failed(first["index"], first["error"] or "it failed")
        return [d["outputs"] or {} for d in summary["done"]]


def wait_for_plan(client: GrantClient) -> dict:
    """Pod 0's plan, once it has queued the shards (another pod's first step)."""
    while True:
        try:
            return client._grant("GET", "shards/plan").json()["plan"]
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code != 404:
                raise
            time.sleep(POLL_SECONDS)  # not planned yet
