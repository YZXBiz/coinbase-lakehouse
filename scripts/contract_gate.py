"""CI gate: refuse a contract change that breaks consumers without a major version bump.

usage: contract_gate.py BASE_REF    (e.g. the commit before a push, or origin/main for a branch)
"""

import subprocess
import sys

import yaml

from governance import contracts


def git(*args: str) -> subprocess.CompletedProcess[str]:
    # Fixed git subcommands; the only variable part is a ref given by CI.
    return subprocess.run(["git", *args], capture_output=True, text=True, check=False)  # noqa: S603, S607


def at(ref: str, name: str) -> contracts.Contract | None:
    shown = git("show", f"{ref}:governance/contracts/{name}")
    return contracts.parse(yaml.safe_load(shown.stdout)) if shown.returncode == 0 else None


def main() -> None:
    base = sys.argv[1]
    problems = []
    current = contracts.load()
    for name, new in current.items():
        old = at(base, name)
        if old is not None and (problem := contracts.version_problem(old, new)) is not None:
            problems.append(problem)
    listed = git("ls-tree", "--name-only", f"{base}:governance/contracts")
    problems += [f"{name}: contract deleted" for name in listed.stdout.split() if name not in current]
    for p in problems:
        print(f"::error::{p}")
    print(f"contracts checked against {base}: {len(problems)} problem(s)")
    sys.exit(1 if problems else 0)


if __name__ == "__main__":
    main()
