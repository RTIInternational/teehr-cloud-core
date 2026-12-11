#!/usr/bin/env python3
"""Move JupyterHub users' home volumes from one namespace to another, keeping the data.

A user's home is a PersistentVolumeClaim, ``claim-<user>``, that KubeSpawner made in
JupyterHub's namespace; its volume (EBS on remote) holds the files. Claims can't move
between namespaces, but volumes can be bound to a new claim. For each home, this:

1. sets the volume's reclaim policy to Retain, so deleting the old claim keeps it;
2. makes the same claim (name, labels, size, class) in the new namespace, bound to
   that volume by name;
3. deletes the old claim and points the volume at the new one;
4. waits for the new claim to bind, then restores the volume's reclaim policy.

KubeSpawner finds a user's claim by name, so their next server mounts the same home.
Run it with every user server stopped (it refuses otherwise), after the new namespace
exists. Without ``--apply`` it only says what it would do. Running it again skips homes
already moved.

    python3 scripts/move-jupyter-homes.py --context <ctx> --from teehr-hub \\
        --to teehr-hub-jupyter [--apply]
"""

import argparse
import json
import subprocess
import sys
import time

#: Claims KubeSpawner makes for users' homes.
HOME_LABELS = "component=singleuser-storage"
#: Annotations the API server and binder set; a new claim gets its own.
DROPPED_ANNOTATIONS = ("pv.kubernetes.io/", "volume.beta.kubernetes.io/",
                       "volume.kubernetes.io/", "kubectl.kubernetes.io/")  # fmt: skip


def kubectl(context: str, *args: str, data: dict | None = None) -> str:
    command = ["kubectl", "--context", context, *args]
    done = subprocess.run(command, input=json.dumps(data) if data else None,
                          capture_output=True, text=True, check=False)  # fmt: skip
    if done.returncode != 0:
        sys.exit(f"✗ kubectl {' '.join(args)}: {done.stderr.strip()}")
    return done.stdout


def get(context: str, *args: str) -> dict:
    return json.loads(kubectl(context, "get", *args, "-o", "json"))


def new_claim(old: dict, to: str) -> dict:
    meta = old["metadata"]
    return {
        "apiVersion": "v1",
        "kind": "PersistentVolumeClaim",
        "metadata": {
            "name": meta["name"],
            "namespace": to,
            "labels": meta.get("labels", {}),
            "annotations": {
                k: v
                for k, v in meta.get("annotations", {}).items()
                if not k.startswith(DROPPED_ANNOTATIONS)
            },
        },
        "spec": {
            "accessModes": old["spec"]["accessModes"],
            "resources": {"requests": old["spec"]["resources"]["requests"]},
            "storageClassName": old["spec"].get("storageClassName"),
            "volumeMode": old["spec"].get("volumeMode", "Filesystem"),
            "volumeName": old["spec"]["volumeName"],
        },
    }


def move(context: str, old: dict, to: str, apply: bool) -> None:
    name, frm = old["metadata"]["name"], old["metadata"]["namespace"]
    volume = old["spec"].get("volumeName")
    if not volume:
        print(f"- {name}: not bound to a volume; skipped")
        return
    pv = get(context, "pv", volume)
    policy = pv["spec"].get("persistentVolumeReclaimPolicy", "Delete")
    size = old["spec"]["resources"]["requests"].get("storage")
    print(f"- {name}: volume {volume} ({size}, {policy}) {frm} → {to}")
    if not apply:
        return
    if policy != "Retain":
        kubectl(context, "patch", "pv", volume, "--type", "merge",
                "-p", '{"spec":{"persistentVolumeReclaimPolicy":"Retain"}}')  # fmt: skip
    kubectl(context, "apply", "-f", "-", data=new_claim(old, to))
    kubectl(context, "delete", "pvc", name, "-n", frm, "--wait=true")
    claim_ref = {"spec": {"claimRef": {"apiVersion": "v1", "kind": "PersistentVolumeClaim",
                                       "namespace": to, "name": name,
                                       "uid": None, "resourceVersion": None}}}  # fmt: skip
    kubectl(
        context, "patch", "pv", volume, "--type", "merge", "-p", json.dumps(claim_ref)
    )
    for _ in range(60):
        if get(context, "pvc", name, "-n", to)["status"].get("phase") == "Bound":
            break
        time.sleep(2)
    else:
        sys.exit(f"✗ {to}/{name} didn't bind to {volume}: the volume is kept (Retain)")
    if policy != "Retain":
        kubectl(context, "patch", "pv", volume, "--type", "merge",
                "-p", json.dumps({"spec": {"persistentVolumeReclaimPolicy": policy}}))  # fmt: skip
    print(f"  ✓ bound in {to}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--context", required=True)
    parser.add_argument("--from", dest="frm", required=True)
    parser.add_argument("--to", required=True)
    parser.add_argument("--apply", action="store_true")
    a = parser.parse_args()
    running = get(a.context, "pods", "-n", a.frm, "-l", "component=singleuser-server")
    if running["items"]:
        names = ", ".join(p["metadata"]["name"] for p in running["items"])
        sys.exit(f"✗ user servers are running in {a.frm}: {names}. Stop them first.")
    get(a.context, "namespace", a.to)  # exists (deploy jupyter-namespace first)
    homes = get(a.context, "pvc", "-n", a.frm, "-l", HOME_LABELS)["items"]
    moved = {c["metadata"]["name"]
             for c in get(a.context, "pvc", "-n", a.to, "-l", HOME_LABELS)["items"]}  # fmt: skip
    print(f"{len(homes)} home(s) in {a.frm}; {len(moved)} already in {a.to}"
          f"{'' if a.apply else ' (dry run: --apply to move)'}")  # fmt: skip
    for claim in homes:
        if claim["metadata"]["name"] in moved:
            print(f"- {claim['metadata']['name']}: already in {a.to}; skipped")
            continue
        move(a.context, claim, a.to, a.apply)


if __name__ == "__main__":
    main()
