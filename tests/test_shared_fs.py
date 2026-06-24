"""Unit checks for the verkko shared-fs plugin changes.

Stubs the Batch client so build_job_definition() never touches AWS. Verifies:
  1. mem_gb fallback  — mem_gb-only job -> memory = mem_gb*1024 MiB (OOM bug fix)
  2. mem_mb precedence — mem_mb wins when both set
  3. neither set       — defaults to 1024 MiB
  4. FSx mount         — SNAKEMAKE_AWS_BATCH_SHARED_FS_MOUNT injects volumes/mountPoints
  5. no mount          — absent env var leaves volumes/mountPoints out
Run inside the container's coordinator env.
"""
import os
import sys
from types import SimpleNamespace

from snakemake_executor_plugin_aws_batch.batch_job_builder import BatchJobBuilder


class FakeResources(dict):
    """job.resources behaves like a Mapping with .get in the real code."""


def make_job(resources, threads=4):
    return SimpleNamespace(
        name="testrule",
        threads=threads,
        resources=FakeResources(resources),
    )


class StubBatchClient:
    """Captures register_job_definition kwargs; no AWS calls."""

    def __init__(self):
        self.captured = None

    # platform detection -> force EC2 by returning an EC2 compute env
    def describe_job_queues(self, jobQueues):
        return {
            "jobQueues": [
                {"computeEnvironmentOrder": [{"computeEnvironment": "ce-arn"}]}
            ]
        }

    def describe_compute_environments(self, computeEnvironments):
        return {"computeEnvironments": [{"computeResources": {"type": "EC2"}}]}

    def register_job_definition(self, **kwargs):
        self.captured = kwargs
        return {"jobDefinitionName": kwargs["jobDefinitionName"], "revision": 1}


def build(resources, threads=4):
    client = StubBatchClient()
    settings = SimpleNamespace(
        job_queue="q", job_role="role-arn", tags={}, task_timeout=None,
        scheduling_priority=None,
    )
    builder = BatchJobBuilder(
        logger=SimpleNamespace(warning=lambda *a, **k: None,
                               info=lambda *a, **k: None),
        job=make_job(resources, threads),
        envvars={},
        container_image="img",
        settings=settings,
        job_command="echo hi",
        batch_client=client,
    )
    builder.build_job_definition()
    return client.captured["containerProperties"]


def mem_of(cp):
    for r in cp["resourceRequirements"]:
        if r["type"] == "MEMORY":
            return int(r["value"])
    raise AssertionError("no MEMORY requirement")


failures = []


def check(name, cond):
    print(f"  [{'PASS' if cond else 'FAIL'}] {name}")
    if not cond:
        failures.append(name)


print("=== memory key handling ===")
check("mem_gb=64 -> 65536 MiB (OOM fix)", mem_of(build({"mem_gb": 64})) == 64 * 1024)
check("mem_gb=16 only -> 16384 MiB", mem_of(build({"mem_gb": 16})) == 16 * 1024)
# The real-world verkko case: --default-resources sets mem_mb=4000 on EVERY job,
# while the rule declares mem_gb=16. Must take the larger (16 GB) or findErrors OOMs.
check("mem_mb=4000 + mem_gb=16 -> 16384 MiB (max, the OOM bug)",
      mem_of(build({"mem_mb": 4000, "mem_gb": 16})) == 16 * 1024)
check("mem_mb=2048 + mem_gb=1 -> 2048 MiB (larger mem_mb wins)",
      mem_of(build({"mem_mb": 2048, "mem_gb": 1})) == 2048)
check("mem_mb only (8000) -> 8000 MiB", mem_of(build({"mem_mb": 8000})) == 8000)
check("neither -> 1024 MiB default", mem_of(build({})) == 1024)

print("=== FSx shared-fs mount injection ===")
os.environ.pop("SNAKEMAKE_AWS_BATCH_SHARED_FS_MOUNT", None)
cp_no = build({"mem_gb": 8})
check("no env var -> no volumes", "volumes" not in cp_no)
check("no env var -> no mountPoints", "mountPoints" not in cp_no)

os.environ["SNAKEMAKE_AWS_BATCH_SHARED_FS_MOUNT"] = "/fsx"
cp_yes = build({"mem_gb": 8})
check("env var -> volumes sourcePath=/fsx",
      cp_yes.get("volumes", [{}])[0].get("host", {}).get("sourcePath") == "/fsx")
check("env var -> mountPoints containerPath=/fsx",
      cp_yes.get("mountPoints", [{}])[0].get("containerPath") == "/fsx")
check("env var -> mount writable",
      cp_yes.get("mountPoints", [{}])[0].get("readOnly") is False)
os.environ.pop("SNAKEMAKE_AWS_BATCH_SHARED_FS_MOUNT", None)

print()
if failures:
    print(f"FAILED: {failures}")
    sys.exit(1)
print("ALL CHECKS PASSED")
