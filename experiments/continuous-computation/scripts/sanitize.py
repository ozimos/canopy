#!/usr/bin/env python3
"""Sanitize and verify JSON result files contain no host identifiers,
user paths, or credentials."""
import json, os, re, socket, sys

def check_dir(d):
    bad_patterns = [
        (re.compile(r"/root/"), "absolute /root/ path"),
        (re.compile(r"/home/[^/]+/"), "absolute /home/ path"),
        (re.compile(r"gho_[A-Za-z0-9]+"), "GitHub token"),
        (re.compile(r"password\s*[:=]\s*['\"][^'\"]+['\"]", re.I), "password literal"),
    ]
    hostname = socket.gethostname()
    if hostname and len(hostname) > 3 and hostname not in ("localhost", "runner"):
        bad_patterns.append((re.compile(re.escape(hostname)), "host name"))

    issues = []
    for name in sorted(os.listdir(d)):
        if not name.endswith(".json"):
            continue
        path = os.path.join(d, name)
        with open(path) as f:
            raw = f.read()
        # Pretty-print valid JSON consistently
        obj = json.loads(raw)
        clean = json.dumps(obj, indent=2) + "\n"
        with open(path, "w") as f:
            f.write(clean)
        for pat, label in bad_patterns:
            if pat.search(clean):
                issues.append(f"{path}: matched {label}")
    if issues:
        for i in issues:
            print("SANITIZE FAIL:", i, file=sys.stderr)
        sys.exit(1)
    print(f"SANITIZE OK: {d}")

if __name__ == "__main__":
    check_dir(sys.argv[1] if len(sys.argv) > 1 else "results")
