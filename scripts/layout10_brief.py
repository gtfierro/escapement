"""Print a single layout 10 implementation brief from the checked-out plan.

The Markdown assignments own the instructions. This helper validates their
structure and attaches the integration commit so workers can share a base.
It never checks out a branch or starts an agent.
"""

import argparse
import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PLAN = ROOT / "docs/layout-10"
ROLES = "LEAD CATALOG FILES READ WRITE ENGINE SETTLE DURABLE QA API APP REPLAY".split()
GATES = [f"H{i}" for i in range(6)]
APP_BASE = "e9e32e15c2f50df55c4062204b6180e8aaca0464"


def require(condition, message):
    """Fail with a useful error even when Python assertions are disabled."""
    if not condition:
        raise SystemExit(f"Invalid implementation packet — {message}")


def load_assignments():
    """Check every assignment and gate before printing any worker instructions."""
    agents = (PLAN / "agents.md").read_text()
    ledger = (PLAN / "acceptance.md").read_text()
    intro, *sections = agents.split("\n## ")
    tasks = {}
    for section in sections:
        title, _, body = section.partition("\n")
        role, sep, _ = title.partition(" — ")
        require(sep and role not in tasks, f"invalid or repeated title {title}")
        for field in ("Own", "Start", "Deliver", "Prove"):
            require(body.count(f"**{field}**") == 1, f"{role} needs one {field} field")
        tasks[role] = section.strip()
    require(list(tasks) == ROLES, "check role names and order")
    require(APP_BASE in tasks["APP"], "Acquirium base disagrees with helper")
    rows = re.findall(r"^\| (H\d+) \| ([^|]+) \|", ledger, re.M)
    require([key for key, _ in rows] == GATES, "expected gates H0 through H5")
    owners = {role for _, names in rows for role in names.split(", ")}
    require(owners == set(tasks), "gate owners must cover exactly the assignments")
    return intro.split("\n\n", 2)[2].strip(), tasks


def check_links():
    """Check local links and their heading anchors, including references to reports."""
    for path in [ROOT / "IMPLEMENTATION.md", *PLAN.glob("*.md")]:
        for link in re.findall(r"\]\(([^)]+)\)", path.read_text()):
            if "://" in link:
                continue
            name, _, anchor = link.partition("#")
            target = path.parent / name if name else path
            require(target.is_file(), f"{path.name} links to missing {link}")
            if anchor:
                titles = re.findall(r"^#+ (.+)$", target.read_text(), re.M)
                anchors = {re.sub(r"[^\w -]", "", t.lower()).replace(" ", "-") for t in titles}
                require(anchor in anchors, f"{path.name} has broken anchor {link}")
    for item in ("AGENTS.md", "docs/evaluator-design.md", "crates/escapement/src/series/store.rs",
                 "crates/escapement/src/store/duck.rs", "benchmarks/segment_index/tiered.py"):
        require((ROOT / item).is_file(), f"missing reference {item}")


def brief(role, assignment, common, sha):
    """Bind one worker's instructions to the integration tree at generation time."""
    if role == "LEAD":
        work = (
            "Implement the plan. Coordinate parallel agents as available. Keep this "
            "worktree for integration. Create separate worktrees, issue the H0 SHA "
            "and refresh briefs before dependent work. Own all final evidence."
        )
    elif role == "APP":
        work = (
            f"Use a separate Acquirium worktree based on {APP_BASE}. "
            "Use the Escapement checkout for the packet and candidate wheel only."
        )
    else:
        work = (
            f"Use the private worktree assigned by LEAD (suggested ../layout10-{role.lower()}, "
            f"branch layout10/{role.lower()}). Verify its base before editing. "
            "If started on the seed, integrate H0 before handing back implementation."
        )
    return f"""# Assignment for {role}

Act as {role}. Implement your portion of Escapement layout 10.
The Escapement packet is at {ROOT} on the originating host.
Escapement integration revision at dispatch is `{sha}`.
{work}

Read AGENTS.md, IMPLEMENTATION.md, docs/layout-10/contract.md,
docs/layout-10/agents.md and docs/layout-10/acceptance.md at that revision.
Use the packet over historical design notes. Respect repository guidance.
Deliver real DuckDB plus immutable Parquet, preserving atomic swaps, reader
leases and the Step 5 evaluator. PostgreSQL behavior is deferred. Existing
stores migrate externally. No legacy compatibility path.

{common}

## {assignment}

## Working agreement

Coordinate with the named providers. Keep comments and docstrings close
to any visibility, locking and recovery decisions. Use uv run for Python.
Work locally. Do not push, open a PR, deploy, modify a reference archive
or start an uncoordinated benchmark. Preserve unrelated changes. Make
small local commits with an imperative subject, short prose body and no
attribution trailers. Never substitute prototype results for engine tests.

Return the actual base and commit SHAs, paths changed, exact commands,
counts, evidence locations, remaining risks, blockers and next owner.
Separate passing gates from incomplete work. Report a minimal reproducer
for each failure."""


def main():
    """Validate the packet and list roles or print one ready-to-send brief."""
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--check", action="store_true", help="verify packet consistency")
    action.add_argument("--list", action="store_true", help="show assignments")
    action.add_argument("role", nargs="?", choices=ROLES, type=str.upper)
    args = parser.parse_args()
    common, tasks = load_assignments()
    check_links()
    if args.list:
        for section in tasks.values():
            print(section.splitlines()[0])
        return
    sha = subprocess.check_output(["git", "-C", str(ROOT), "rev-parse", "HEAD"], text=True).strip()
    if args.check:
        for role, section in tasks.items():
            prompt = brief(role, section, common, sha)
            require(sha in prompt and section in prompt, f"incomplete brief for {role}")
        print(f"Verified {len(tasks)} assignments, {len(GATES)} gates and packet links.")
    else:
        print(brief(args.role, tasks[args.role], common, sha))


if __name__ == "__main__":
    main()
