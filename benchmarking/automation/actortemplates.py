# Copyright 2026 The Agent Substrate Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Creates and deletes benchmark ActorTemplates, and the actors made from
them.

Every template goes in the benchmark-workloads atespace through kubectl-ate,
and an existing template of the same name is deleted first, because templates
are immutable. The actors made from that template are deleted before it.
Deleting a template also deletes its golden actor and snapshot. Manifests
with ko:// container images are resolved through `ko resolve` before they
reach kubectl-ate.
Commands run from the substrate repo root. A command run with util.run,
such as the kubectl-ate build, raises subprocess.CalledProcessError when it
fails, and its output is already in the log.
"""

import atexit
import functools
import json
import shutil
import subprocess
import tempfile
import time
from pathlib import Path

import yaml

from util import run

ATESPACE = "benchmark-workloads"
BENCHMARK_ATESPACE = "benchmark"
BENCHMARK_RUNNER_USER = "user:spiffe://cluster.local/ns/benchmarking/sa/benchmark-runner"
POLL_INTERVAL_SECS = 5
DELETE_TIMEOUT_SECS = 600


def otlp_endpoint() -> str:
    """Read OTEL_EXPORTER_OTLP_ENDPOINT from the ate-otel-config ConfigMap
    in ate-system, the same collector endpoint the control plane uses."""
    got = subprocess.run(
        [
            "kubectl",
            "get",
            "configmap",
            "ate-otel-config",
            "--namespace=ate-system",
            "-o",
            "jsonpath={.data.OTEL_EXPORTER_OTLP_ENDPOINT}",
        ],
        capture_output=True,
        text=True,
    )
    endpoint = got.stdout.strip()
    if got.returncode or not endpoint:
        detail = f": {got.stderr.strip()}" if got.stderr.strip() else ""
        raise RuntimeError(
            "cannot read OTEL_EXPORTER_OTLP_ENDPOINT from the ate-otel-config "
            f"ConfigMap in ate-system{detail}"
        )
    return endpoint


def apply(manifests: list[str], timeout_secs: int = 300, *, preview: bool = False) -> None:
    """Create each manifest's ActorTemplate and wait until every golden
    snapshot exists. Resolves ko:// container images through ko resolve before
    mutating cluster state. Raises ValueError for a manifest outside the
    atespace, subprocess.CalledProcessError when building kubectl-ate,
    resolving images, or a create fails, and RuntimeError when another
    kubectl-ate call or a snapshot fails, a snapshot times out, or actors of
    an existing template remain DELETE_TIMEOUT_SECS after deletion."""
    template_names = []
    for m in manifests:
        metadata = yaml.safe_load(m)["metadata"]
        if metadata.get("atespace") != ATESPACE:
            raise ValueError(f"actor template {metadata['name']!r} must be in atespace {ATESPACE!r}")
        template_names.append(metadata["name"])
    resolved = [_resolve_images(m) if "ko://" in m else m for m in manifests]
    kubectl_ate = _kubectl_ate()
    # The store enforces that a template's atespace exists at create time.
    _run_unless(kubectl_ate, ["create", "atespace", ATESPACE], "AlreadyExists")
    # Filter through existing templates instead of probing absent names: under
    # stored structural tuples with OpenFGA caching enabled, get/delete on a
    # nonexistent template returns PermissionDenied and negatively caches the
    # empty Read for up to TTL, breaking _wait_ready and CreateActor.
    existing = set(_list_template_names(kubectl_ate))
    present = [n for n in template_names if n in existing]
    if present:
        _delete_actors(kubectl_ate, present)
    create_args = (["--preview"] if preview else []) + ["create", "actor-template", "-f", "-"]
    for name, manifest in zip(template_names, resolved):
        if name in existing:
            _run_unless(kubectl_ate, ["delete", "actor-template", name, "-a", ATESPACE], "NotFound")
        run([kubectl_ate, *create_args], input=manifest, text=True)
    for name in template_names:
        print(f"Waiting for the {ATESPACE}/{name} golden snapshot...", flush=True)
        _wait_ready(kubectl_ate, name, timeout_secs)


def ensure_benchmark_runner_policies() -> None:
    """Create the benchmark atespace and grant benchmark-runner stored viewer
    access on benchmark-workloads and editor access on benchmark.

    Hot-path authz benchmarks drop benchmark-runner from
    --ateapi-authz-bootstrap-owners so every RPC exercises stored policies.
    """
    kubectl_ate = _kubectl_ate()
    _run_unless(kubectl_ate, ["create", "atespace", ATESPACE], "AlreadyExists")
    _replace_access_policy(kubectl_ate, ATESPACE, "viewer")
    _run_unless(kubectl_ate, ["create", "atespace", BENCHMARK_ATESPACE], "AlreadyExists")
    _replace_access_policy(kubectl_ate, BENCHMARK_ATESPACE, "editor")


def _replace_access_policy(kubectl_ate: str, atespace: str, role: str) -> None:
    got = subprocess.run(
        [kubectl_ate, "delete", "access-policy", "-a", atespace],
        capture_output=True,
        text=True,
    )
    if got.returncode and "code = NotFound" not in got.stderr and "has no access policy" not in got.stderr:
        raise RuntimeError(f"kubectl-ate delete access-policy -a {atespace} failed: {got.stderr.strip()}")
    manifest = (
        "metadata:\n"
        "  name: default\n"
        "bindings:\n"
        f"- role: {role}\n"
        "  members:\n"
        f"  - {BENCHMARK_RUNNER_USER}\n"
    )
    run([kubectl_ate, "create", "access-policy", "-a", atespace, "-f", "-"], input=manifest, text=True)


def _resolve_images(manifest: str) -> str:
    """Resolve ko:// image references to pushed digests via ko resolve."""
    return run(
        ["hack/run-tool.sh", "ko", "resolve", "-f", "-"],
        input=manifest,
        stdout=subprocess.PIPE,
        text=True,
    ).stdout


def _atespace_exists(kubectl_ate: str, name: str) -> bool:
    """Report whether name is listed by ListAtespaces (a global check
    unaffected by stored atespace links)."""
    got = subprocess.run([kubectl_ate, "get", "atespaces", "-o", "json"], capture_output=True, text=True)
    if got.returncode:
        raise RuntimeError(f"kubectl-ate get atespaces failed: {got.stderr.strip()}")
    return any(a["metadata"]["name"] == name for a in json.loads(got.stdout).get("atespaces", []))


def _list_template_names(kubectl_ate: str) -> list[str]:
    if not _atespace_exists(kubectl_ate, ATESPACE):
        return []
    got = subprocess.run(
        [kubectl_ate, "get", "actor-templates", "-a", ATESPACE, "-o", "json"], capture_output=True, text=True
    )
    if got.returncode:
        if "code = NotFound" in got.stderr:
            return []
        raise RuntimeError(f"kubectl-ate get actor-templates failed: {got.stderr.strip()}")
    return [t["metadata"]["name"] for t in json.loads(got.stdout).get("actorTemplates", [])]


def names() -> list[str]:
    """The templates in the atespace. Empty when ate-system has no
    ate-api-server or the atespace doesn't exist."""
    if not _api_server_installed():
        return []
    return _list_template_names(_kubectl_ate())


def delete(template_names: list[str]) -> None:
    """Delete all actors across every atespace made from the named templates,
    re-checking ListActors until none remain (in case a runner is still
    creating actors), then delete the templates. Deleting a template leaves
    its actors and their external volumes, so actors go first. A template
    that doesn't exist is fine, and so is a cluster without ate-api-server,
    which has no templates. Raises RuntimeError when a command fails or
    actors remain after DELETE_TIMEOUT_SECS."""
    if not template_names or not _api_server_installed():
        return
    kubectl_ate = _kubectl_ate()
    existing = set(_list_template_names(kubectl_ate))
    present = [n for n in template_names if n in existing]
    if not present:
        return
    _delete_actors(kubectl_ate, present)
    for name in present:
        _run_unless(kubectl_ate, ["delete", "actor-template", name, "-a", ATESPACE], "NotFound")


def delete_atespace() -> None:
    """Delete the benchmark-workloads atespace if it exists and is empty.
    Safe when ate-api-server is absent or other templates remain."""
    if not _api_server_installed():
        return
    kubectl_ate = _kubectl_ate()
    if not _atespace_exists(kubectl_ate, ATESPACE):
        return
    got = subprocess.run(
        [kubectl_ate, "delete", "atespace", ATESPACE],
        capture_output=True,
        text=True,
    )
    if got.returncode and "code = NotFound" not in got.stderr:
        print(f"atespace {ATESPACE} not deleted: {got.stderr.strip()}", flush=True)


def _api_server_installed() -> bool:
    got = run(
        ["kubectl", "get", "deployment", "ate-api-server", "-n", "ate-system", "-o", "name", "--ignore-not-found"],
        stdout=subprocess.PIPE,
        text=True,
    )
    return bool(got.stdout.strip())


def _delete_actors(kubectl_ate: str, templates: list[str]) -> None:
    # Deleting a template removes its golden actor, which lives in ATESPACE
    # and is named after the template's UID.
    golden = {_template_uid(kubectl_ate, t) for t in templates}
    # By UID, so an actor recreated under a deleted one's name while a runner
    # is still shutting down is deleted too.
    deleted: set[str] = set()
    deadline = time.monotonic() + DELETE_TIMEOUT_SECS
    while True:
        left = [
            a["metadata"]
            for a in _list_actors(kubectl_ate)
            if a.get("actorTemplate", {}).get("atespace") == ATESPACE
            and a.get("actorTemplate", {}).get("name") in templates
            and not (a["metadata"].get("atespace", ATESPACE) == ATESPACE and a["metadata"]["name"] in golden)
        ]
        if not left:
            return
        # Delete each actor once, including any created concurrently after the
        # first listing.
        for meta in left:
            if time.monotonic() >= deadline:
                raise RuntimeError(f"{len(left)} actors still listed after {DELETE_TIMEOUT_SECS}s")
            if meta["uid"] not in deleted:
                actor_atespace = meta.get("atespace", ATESPACE)
                got = subprocess.run(
                    [kubectl_ate, "delete", "actor", meta["name"], "-a", actor_atespace],
                    capture_output=True,
                    text=True,
                )
                if got.returncode:
                    if "code = PermissionDenied" in got.stderr:
                        # Under stored actor tuples, an actor deleted by a
                        # shutting-down runner between list and delete returns
                        # PermissionDenied. Skip without marking deleted so the
                        # next list confirms it is gone or DELETE_TIMEOUT_SECS
                        # catches a stuck actor.
                        continue
                    if "code = NotFound" not in got.stderr:
                        raise RuntimeError(
                            f"kubectl-ate delete actor {meta['name']} -a {actor_atespace} failed: {got.stderr.strip()}"
                        )
                deleted.add(meta["uid"])
        if time.monotonic() >= deadline:
            raise RuntimeError(f"{len(left)} actors still listed after {DELETE_TIMEOUT_SECS}s")
        time.sleep(POLL_INTERVAL_SECS)


def _template_uid(kubectl_ate: str, name: str) -> str:
    """The template's UID, or "" if it doesn't exist."""
    got = subprocess.run(
        [kubectl_ate, "get", "actor-template", name, "-a", ATESPACE, "-o", "json"], capture_output=True, text=True
    )
    if got.returncode:
        if "code = NotFound" in got.stderr:
            return ""
        raise RuntimeError(f"kubectl-ate get actor-template {name} failed: {got.stderr.strip()}")
    return json.loads(got.stdout)["metadata"]["uid"]


def _list_actors(kubectl_ate: str) -> list[dict]:
    got = subprocess.run([kubectl_ate, "get", "actors", "-A", "-o", "json"], capture_output=True, text=True)
    if got.returncode:
        raise RuntimeError(f"kubectl-ate get actors failed: {got.stderr.strip()}")
    # protojson leaves out an empty list.
    return json.loads(got.stdout).get("actors", [])


@functools.cache
def _kubectl_ate() -> str:
    """Build kubectl-ate from the checkout on first use and return its path.
    The orchestrator uses one checkout for the whole run, so later calls
    reuse the binary."""
    d = tempfile.mkdtemp(prefix="kubectl-ate-")
    atexit.register(shutil.rmtree, d, ignore_errors=True)
    path = str(Path(d, "kubectl-ate"))
    run(["go", "build", "-o", path, "./cmd/kubectl-ate"])
    return path


def _run_unless(kubectl_ate: str, args: list[str], code: str) -> None:
    """Run kubectl-ate, treating a failure with gRPC status code as success."""
    got = subprocess.run([kubectl_ate, *args], capture_output=True, text=True)
    if got.returncode and f"code = {code}" not in got.stderr:
        raise RuntimeError(f"kubectl-ate {' '.join(args)} failed: {got.stderr.strip()}")


def _wait_ready(kubectl_ate: str, name: str, timeout_secs: int) -> None:
    deadline = time.monotonic() + timeout_secs
    last_error = ""
    while time.monotonic() < deadline:
        got = subprocess.run(
            [kubectl_ate, "get", "actor-template", name, "-a", ATESPACE, "-o", "json"],
            capture_output=True,
            text=True,
        )
        if got.returncode:
            last_error = got.stderr.strip()
        else:
            status = json.loads(got.stdout).get("status", {}).get("goldenSnapshotStatus", {})
            if status.get("goldenTag", {}).get("name"):
                return
            if status.get("errorMessage"):
                raise RuntimeError(f"actor template {ATESPACE}/{name} failed: {status['errorMessage']}")
        time.sleep(POLL_INTERVAL_SECS)
    detail = f"; last kubectl-ate error: {last_error}" if last_error else ""
    raise RuntimeError(f"timed out waiting for actor template {ATESPACE}/{name} golden snapshot{detail}")
