"""Check the local GraphDB models with Z3. No server or Python package needed."""

from pathlib import Path
import re
import subprocess
import sys


def check(path, seen):
    text = path.read_text(encoding="utf-8")
    labels = re.findall(r'^\(echo "((?:proof|witness) [A-Za-z0-9_.-]+)"\)$', text, re.M)
    if not labels:
        raise ValueError(f"{path.name} has no obligations")
    expected = []
    counts = [0, 0]
    for label in labels:
        kind, name = label.split()
        if name in seen:
            raise ValueError(f"duplicate obligation {name}")
        seen.add(name)
        # Satisfiable premises guard against proving a claim by contradiction
        # in its assumptions. A witness instead asserts the failing trace.
        expected.extend([label, "sat"])
        if kind == "proof":
            expected.append("unsat")
        counts[kind == "witness"] += 1
    proc = subprocess.run(
        ["z3", "-smt2", "-in"], input=text, text=True, capture_output=True,
        check=False, timeout=90,
    )
    lines = proc.stdout.splitlines()
    if proc.returncode or proc.stderr:
        raise ValueError(f"{path.name}\n{proc.stderr}{proc.stdout}")
    if lines != expected:
        label = path.name
        for i in range(max(len(lines), len(expected))):
            got = lines[i] if i < len(lines) else "<missing>"
            want = expected[i] if i < len(expected) else "<end>"
            if " " in want:
                label = want
            if got != want:
                raise ValueError(f"{path.name} {label} expected {want}, got {got}")
    print(f"{path.name}   {counts[0]} proofs   {counts[1]} witnesses")
    return counts


def main():
    seen = set()
    files = sorted(Path(__file__).parent.glob("*.smt2"))
    if not files:
        raise ValueError("no models found")
    totals = [check(path, seen) for path in files]
    print(f"Total   {sum(p for p, _ in totals)} proofs   {sum(w for _, w in totals)} witnesses")


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, subprocess.TimeoutExpired) as error:
        sys.exit(str(error))
