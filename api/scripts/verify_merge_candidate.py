#!/usr/bin/env python3
"""Fail closed unless an exact SHA passed Bifrost's merge-candidate gate.

Upstream merges through a queue, so main only ever receives a commit whose exact
candidate was built and gated by a ``merge_group`` run. This fork merges directly
to ``main``, which produces no such run and no ``candidate-<sha>`` images, so
promotion has nothing to promote. ``--skip-when-no-merge-group`` turns that case
into an explicit skip; every other invariant still fails closed.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Callable
from typing import Any
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen


REQUIRED_JOBS = {
    "Lint & Type Check",
    "Unit Tests",
    "Client Unit Tests",
    "E2E Tests (shard 1/3)",
    "E2E Tests (shard 2/3)",
    "E2E Tests (shard 3/3)",
    "Critical Browser Smoke",
    "Build API Dev Candidate (amd64)",
    "Build API Dev Candidate (arm64)",
    "Publish API Dev Candidate",
    "Build Client Dev Candidate (amd64)",
    "Build Client Dev Candidate (arm64)",
    "Publish Client Dev Candidate",
    "E2E Tests",
}
CI_WORKFLOW_PATH = ".github/workflows/ci.yml"


def _github_json(url: str) -> dict[str, Any]:
    if not url.startswith("https://api.github.com/"):
        raise ValueError(f"refusing non-GitHub API URL: {url}")

    token = os.environ.get("GITHUB_TOKEN")
    if not token:
        raise RuntimeError("GITHUB_TOKEN is required")
    request = Request(
        url,
        headers={
            "Accept": "application/vnd.github+json",
            "Authorization": f"Bearer {token}",
            "User-Agent": "bifrost-merge-candidate-verifier",
            "X-GitHub-Api-Version": "2022-11-28",
        },
    )
    with urlopen(request, timeout=15) as response:  # noqa: S310
        payload = json.load(response)
    if not isinstance(payload, dict):
        raise ValueError("GitHub returned a non-object response")
    return payload


def merge_group_candidates(
    repository: str,
    sha: str,
    fetch_json: Callable[[str], dict[str, Any]],
) -> list[dict[str, Any]]:
    """Return the CI ``merge_group`` runs recorded for ``sha``."""
    query = urlencode(
        {
            "event": "merge_group",
            "head_sha": sha,
            "per_page": 100,
        }
    )
    runs_url = (
        "https://api.github.com/repos/"
        f"{quote(repository, safe='/')}/actions/runs?{query}"
    )
    runs = fetch_json(runs_url).get("workflow_runs", [])
    return [
        run
        for run in runs
        if run.get("head_sha") == sha
        and run.get("event") == "merge_group"
        and run.get("path") == CI_WORKFLOW_PATH
    ]


def verify_candidate_run(
    run: dict[str, Any],
    fetch_json: Callable[[str], dict[str, Any]],
) -> list[str]:
    """Return invariant violations for one exact-candidate run."""
    jobs_url = run.get("jobs_url")
    if not isinstance(jobs_url, str):
        return ["merge-group run did not provide a jobs URL"]
    separator = "&" if "?" in jobs_url else "?"
    jobs = fetch_json(f"{jobs_url}{separator}per_page=100").get("jobs", [])

    conclusions: dict[str, list[str | None]] = {}
    for job in jobs:
        name = job.get("name")
        if isinstance(name, str) and name in REQUIRED_JOBS:
            conclusions.setdefault(name, []).append(job.get("conclusion"))

    violations: list[str] = []
    for name in sorted(REQUIRED_JOBS):
        observed = conclusions.get(name, [])
        if observed != ["success"]:
            violations.append(
                f"required exact-candidate job {name!r} must appear once and pass; "
                f"observed {observed or 'missing'}"
            )
    return violations


def verify_merge_candidate(
    repository: str,
    sha: str,
    fetch_json: Callable[[str], dict[str, Any]],
) -> list[str]:
    """Return invariant violations for the merge-group run at ``sha``."""
    candidates = merge_group_candidates(repository, sha, fetch_json)
    if len(candidates) != 1:
        return [
            f"expected exactly one {CI_WORKFLOW_PATH} merge_group run for {sha}, "
            f"found {len(candidates)}"
        ]
    return verify_candidate_run(candidates[0], fetch_json)


def _record_skip() -> None:
    """Expose the skip to the workflow when running under GitHub Actions."""
    output_path = os.environ.get("GITHUB_OUTPUT")
    if not output_path:
        return
    with open(output_path, "a", encoding="utf-8") as handle:
        handle.write("skip=true\n")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Verify the exact SHA passed every merge-candidate gate job."
    )
    parser.add_argument("--repository", required=True, help="GitHub owner/repository")
    parser.add_argument("--sha", required=True, help="Exact candidate commit SHA")
    parser.add_argument(
        "--skip-when-no-merge-group",
        action="store_true",
        help=(
            "Exit 0 without promoting when no merge_group run exists at this SHA, "
            "which is always the case for a fork that merges directly to main."
        ),
    )
    args = parser.parse_args(argv)

    if args.skip_when_no_merge_group:
        candidates = merge_group_candidates(args.repository, args.sha, _github_json)
        if not candidates:
            print(
                f"No merge_group candidate for {args.sha}; skipping dev-image "
                "promotion. Direct merges to main do not build candidate images."
            )
            _record_skip()
            return 0

    violations = verify_merge_candidate(
        args.repository,
        args.sha,
        _github_json,
    )
    if not violations:
        print(f"Exact merge candidate {args.sha} passed every required gate job.")
        return 0

    print("Refusing dev-image promotion:", file=sys.stderr)
    for violation in violations:
        print(f"  - {violation}", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
