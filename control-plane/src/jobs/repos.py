"""Icechunk repos a gridded job reads, as its caller (ADR-0021, ADR-0022).

xpublish-api gives the caller short-lived, read-only S3 credentials for the repos they
may read (``POST /api/auth/icechunk-credentials``), as it does for notebooks; the job
asks again before they expire. The pod holds no credentials of its own. Local S3 has
no STS, so there xpublish-api gives none and the job reads with the keys notebooks use
there (``GRIDDED_STORAGE_*``), still only the repos xpublish-api lists for the caller.

teehr-icechunk is imported where it's used: only the gridded image has it.
"""

import os
import time
from datetime import UTC, datetime, timedelta

import httpx

from src.jobs.grant import GrantClient, LoadFailed

CREDENTIALS_PATH = "/api/auth/icechunk-credentials"
#: Ask for new credentials this long before the current ones expire.
EXPIRY_MARGIN = timedelta(minutes=2)


def _ask(base_url: str, grant: str, xpublish_url: str) -> dict:
    """xpublish-api's answer for the job's caller: bucket, prefix, the repos they may
    read and (with STS) credentials for them."""
    client = GrantClient(base_url, grant)
    for fresh in (False, True):
        resp = httpx.post(
            f"{xpublish_url.rstrip('/')}{CREDENTIALS_PATH}",
            headers={"Authorization": f"Bearer {client.token(fresh)}"},
            timeout=30,
        )
        if resp.status_code != 401:
            break
    if resp.is_error:
        raise LoadFailed(
            [f"xpublish-api gave no repo credentials (HTTP {resp.status_code})"]
        )
    return resp.json()


class RepoCredentials:
    """Icechunk's credential callback: the caller's credentials from xpublish-api,
    asked for again when they're about to expire. Plain attributes only (Icechunk
    may pickle it)."""

    def __init__(self, base_url: str, grant: str, xpublish_url: str, initial: dict):
        self.base_url, self.grant, self.xpublish_url = base_url, grant, xpublish_url
        self.initial = initial

    def __call__(self):
        import icechunk as ic

        body = self.initial
        expires = body.get("expires_at_epoch_seconds")
        if expires is None or expires - time.time() <= EXPIRY_MARGIN.total_seconds():
            body = self.initial = _ask(self.base_url, self.grant, self.xpublish_url)
        credentials = body.get("credentials")
        if credentials is None:
            raise PermissionError("xpublish-api gave no credentials for the repos")
        at = datetime.fromtimestamp(body["expires_at_epoch_seconds"], tz=UTC)
        return ic.S3StaticCredentials(
            access_key_id=credentials["access_key_id"],
            secret_access_key=credentials["secret_access_key"],
            session_token=credentials["session_token"],
            expires_after=at - EXPIRY_MARGIN,
        )


def open_repo(client: GrantClient, task: dict, entry: dict):
    """The task's repo (``{project, name, ref, location}``), read as the job's caller;
    refused when xpublish-api doesn't list it for them (they may not read it, or there's
    no such repo), or serves it from elsewhere than its registered location."""
    import icechunk as ic
    from teehr_icechunk import read

    xpublish_url = os.environ.get("XPUBLISH_INTERNAL_URL")
    if not xpublish_url:
        raise LoadFailed(["gridded jobs aren't configured: no XPUBLISH_INTERNAL_URL"])
    body = _ask(client.base_url, client.grant, xpublish_url)
    name = entry["name"]
    if name not in body["repos"]:
        raise LoadFailed(
            [f"no Icechunk repo '{name}' that {task['project']}'s caller may read"]
        )
    bucket, prefix = body["bucket"], f"{body['prefix']}/{name}"
    served, registered = f"s3://{bucket}/{prefix}", entry.get("location")
    if registered and registered.rstrip("/") != served:
        raise LoadFailed([f"'{entry['ref']}' is registered at {registered}, but "
                          f"xpublish-api serves {name} from {served}"])  # fmt: skip
    region = (task.get("catalog") or {}).get("region")
    if body.get("credentials") is not None:
        credentials = RepoCredentials(client.base_url, client.grant, xpublish_url, body)
        storage = ic.s3_storage(
            bucket=bucket, prefix=prefix, region=region, get_credentials=credentials
        )
    elif os.environ.get("AWS_ACCESS_KEY_ID"):  # local S3, no STS
        endpoint = os.environ.get("GRIDDED_STORAGE_ENDPOINT")
        storage = ic.s3_storage(
            bucket=bucket, prefix=prefix, region=region, from_env=True,
            **({"endpoint_url": endpoint, "allow_http": True, "force_path_style": True}
               if endpoint else {}),
        )  # fmt: skip
    else:
        raise LoadFailed(["xpublish-api gave no credentials for the repos"])
    return read.open_repo(storage)
