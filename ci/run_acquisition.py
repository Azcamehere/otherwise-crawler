#!/usr/bin/env python3
"""Run one repository-provided acquisition script under fixed bounds.

The script is executed without a shell, from a checkout that carries no
credentials, with a hard timeout. Only derived data files of an allowed type
and total size may leave the output directory; anything else fails the run so a
raw-content dump cannot be published as a workflow artifact by accident.
"""
import argparse
import json
import os
import re
import signal
import subprocess
import sys
from pathlib import Path

SCRIPT_RE = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_./-]*\.py$")
ALLOWED_SUFFIXES = {".tsv", ".json", ".jsonl"}
MAX_TIMEOUT_MINUTES = 180
MAX_ARGUMENTS = 64
MAX_OUTPUT_BYTES = 50 * 1024 * 1024
CEILING_MIB = 1024  # GitHub Actions artifacts allow far more than GitLab.com's 100 MB; merged output is still capped at 95 so it can be committed


def validate_script(script, prefix, root):
    """Return the resolved script path, which must live under prefix inside root."""
    if not SCRIPT_RE.match(script) or ".." in Path(script).parts:
        raise ValueError(f"Invalid script path: {script!r}")
    prefix = prefix.strip("/") + "/"
    if not script.startswith(prefix):
        raise ValueError(f"Script must be under {prefix}")
    root = Path(root).resolve()
    resolved = (root / script).resolve()
    # Resolve symbolic links before enforcing the prefix, so a link under the prefix cannot
    # reach a file outside it.
    if (root / prefix).resolve() not in resolved.parents or not resolved.is_file():
        raise ValueError(f"Script not found under {prefix} in checkout: {script}")
    return resolved


def parse_arguments(raw):
    """Arguments are a JSON array of strings; the output flag is supplied here, not by the caller."""
    arguments = json.loads(raw or "[]")
    if not isinstance(arguments, list) or len(arguments) > MAX_ARGUMENTS:
        raise ValueError("arguments_json must be an array of at most %d strings" % MAX_ARGUMENTS)
    if not all(isinstance(a, str) and "\x00" not in a for a in arguments):
        raise ValueError("arguments_json must contain only strings")
    if any(a == "--output" or a.startswith("--output=") for a in arguments):
        raise ValueError("--output is provided by the workflow")
    return arguments


def check_output(output, max_bytes=MAX_OUTPUT_BYTES):
    """Fail when the output directory holds a disallowed file type or exceeds the size bound."""
    output = Path(output)
    total = 0
    for path in sorted(output.rglob("*")):
        if path.is_symlink():
            raise ValueError(f"Symbolic link in output: {path.relative_to(output)}")
        if path.is_file():
            if path.suffix not in ALLOWED_SUFFIXES:
                raise ValueError(f"Disallowed output file type: {path.relative_to(output)}")
            total += path.stat().st_size
    if total > max_bytes:
        raise ValueError(f"Output exceeds size bound ({total} > {max_bytes} bytes)")
    return total


def run(script, prefix, arguments_json, timeout_minutes, output, root=".", max_mib=50):
    if not 1 <= max_mib <= CEILING_MIB:
        raise ValueError(f"max_mib must be between 1 and {CEILING_MIB}")
    if not 1 <= timeout_minutes <= MAX_TIMEOUT_MINUTES:
        raise ValueError(f"timeout_minutes must be between 1 and {MAX_TIMEOUT_MINUTES}")
    resolved = validate_script(script, prefix, root)
    arguments = parse_arguments(arguments_json)
    output = Path(output).resolve()
    # -s only drops the user site; unlike -I it keeps PYTHONPATH, which names the script
    # directory so sibling imports (for example corpus_graph) work.
    command = [sys.executable, "-s", str(resolved), *arguments, "--output", str(output)]
    env = {"PATH": os.environ.get("PATH", ""), "HOME": os.environ.get("HOME", ""),
           "PYTHONPATH": str(resolved.parent), "PYTHONHASHSEED": "0"}
    # Own process group, so a timeout ends descendants as well as the script itself.
    process = subprocess.Popen(command, env=env, cwd=resolved.parent, start_new_session=True)
    try:
        code = process.wait(timeout=timeout_minutes * 60)
    except BaseException:
        os.killpg(process.pid, signal.SIGKILL)
        process.wait()
        raise
    if code:
        raise subprocess.CalledProcessError(code, command)
    return check_output(output, max_mib * 1024 * 1024)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--script", required=True)
    p.add_argument("--prefix", default="research/")
    p.add_argument("--arguments-json", default="[]")
    p.add_argument("--timeout-minutes", type=int, default=30)
    p.add_argument("--output", required=True)
    p.add_argument("--root", default=".")
    p.add_argument("--max-mib", type=int, default=50)
    args = p.parse_args()
    size = run(args.script, args.prefix, args.arguments_json, args.timeout_minutes, args.output, args.root, args.max_mib)
    print(f"Acquisition complete: {size} bytes of derived data")


if __name__ == "__main__":
    main()
