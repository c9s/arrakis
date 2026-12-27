#!/usr/bin/env python3
"""Checks that a deployed arrakis release works, not only that its pods run.

    deploy/kubernetes/verify.py [--release arrakis] [--namespace arrakis]

Port-forwards to the release's services and polls until, at one moment:
market data has a book in sync for nearly every depth topic, pricing has
priced nearly every topic, few features are stale and half are ready, and
the dashboards answer. Then it looks once more after --hold seconds, so
something that comes up and falls over does not pass. "Nearly" (--share)
leaves room for one exchange being down, which is not the release's fault.
Exits 1 with what is wrong. Uses the current kubectl context.
"""

import argparse
import json
import re
import subprocess
import sys
import time
import urllib.request

PORTS = {"marketdata": 50051, "pricing": 50061, "feature": 50071, "web": 3000}


class Forward:
    """`kubectl port-forward` to one service on a free local port, started again when it dies."""

    def __init__(self, namespace, service, port):
        self.cmd = ["kubectl", "-n", namespace, "port-forward", f"svc/{service}", f":{port}"]
        self.process = None
        self.local = None

    def get(self, path):
        if self.process is None or self.process.poll() is not None:
            self.stop()
            self.process = subprocess.Popen(
                self.cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True
            )
            line = self.process.stdout.readline()  # empty once kubectl exits
            found = re.search(r"127\.0\.0\.1:(\d+)", line)
            if not found:
                self.stop()
                raise OSError("port-forward failed")
            self.local = int(found.group(1))
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{self.local}{path}", timeout=10) as r:
                return r.read()
        except Exception:
            self.stop()  # its pod may be gone: forward to the current one next time
            raise

    def stop(self):
        if self.process is not None:
            self.process.kill()
            self.process.wait()
            self.process = None


def few(names):
    return ", ".join(sorted(names)[:8]) + (f" and {len(names) - 8} more" if len(names) > 8 else "")


def check_marketdata(stats, share):
    books = [t for t in stats["topics"] if ":depth:" in t["topic"]]
    bad = [
        t["topic"]
        for t in books
        if not t["last_update"] or (t["last_stale"] or 0) >= t["last_update"]
    ]
    ok = bool(books) and len(bad) <= len(books) * (1 - share)
    return ok, f"{len(books) - len(bad)}/{len(books)} books in sync" + (f"; not: {few(bad)}" if bad else "")


def check_pricing(stats, share):
    topics = stats["topics"]
    bad = [t["topic"] for t in topics if not t.get("last_update")]
    ok = bool(topics) and len(bad) <= len(topics) * (1 - share)
    return ok, f"{len(topics) - len(bad)}/{len(topics)} topics priced" + (f"; not: {few(bad)}" if bad else "")


def check_feature(stats, share):
    topics = stats["topics"]
    stale = [t["topic"] for t in topics if t.get("status") == "stale"]
    ready = sum(t.get("status") == "ready" for t in topics)
    # Rolling windows take 15 minutes and more to fill, so half ready is enough.
    ok = bool(topics) and len(stale) <= len(topics) * (1 - share) and ready >= len(topics) / 2
    return ok, f"{ready}/{len(topics)} features ready" + (f"; stale: {few(stale)}" if stale else ", none stale")


CHECKS = {"marketdata": check_marketdata, "pricing": check_pricing, "feature": check_feature}


def look(forwards, share):
    """Every check once: [(service, ok, what was seen)]."""
    seen = []
    for name, forward in forwards.items():
        try:
            if name == "web":
                forward.get("/markets")
                seen.append((name, True, "/markets answers"))
            else:
                seen.append((name, *CHECKS[name](json.loads(forward.get("/stats")), share)))
        except Exception as e:  # not up yet, or a bad answer: this look fails
            seen.append((name, False, f"{type(e).__name__}: {e}"))
    return seen


def restarts(namespace, release):
    """Container restarts per pod of the release."""
    out = subprocess.run(
        ["kubectl", "-n", namespace, "get", "pods", "-l", f"app.kubernetes.io/instance={release}", "-o", "json"],
        check=True, capture_output=True, text=True,
    ).stdout  # fmt: skip
    return {
        p["metadata"]["name"]: sum(c["restartCount"] for c in p["status"].get("containerStatuses", []))
        for p in json.loads(out)["items"]
    }


def show(seen):
    for name, ok, what in seen:
        print(f"  {'ok  ' if ok else 'FAIL'} {name:<11} {what}", flush=True)


def main():
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("--release", default="arrakis")
    a.add_argument("--namespace", default="arrakis")
    a.add_argument("--timeout", type=int, default=420, help="seconds to become healthy")
    a.add_argument("--hold", type=int, default=60, help="seconds to stay healthy")
    a.add_argument("--share", type=float, default=0.85, help="share of topics that must be good")
    args = a.parse_args()

    forwards = {
        name: Forward(args.namespace, f"{args.release}-{name}", port) for name, port in PORTS.items()
    }
    try:
        before = restarts(args.namespace, args.release)
        start = time.monotonic()
        while True:
            seen = look(forwards, args.share)
            if all(ok for _, ok, _ in seen):
                break
            if time.monotonic() - start > args.timeout:
                print(f"not healthy after {args.timeout} s:")
                show(seen)
                return 1
            time.sleep(10)
        print(f"healthy after {time.monotonic() - start:.0f} s:")
        show(seen)

        time.sleep(args.hold)
        seen = look(forwards, args.share)
        after = restarts(args.namespace, args.release)
        restarted = [p for p, n in after.items() if n > before.get(p, 0)]
        print(f"after {args.hold} s more:")
        show(seen)
        if restarted:
            print(f"  FAIL restarted: {few(restarted)}")
        return 0 if all(ok for _, ok, _ in seen) and not restarted else 1
    finally:
        for forward in forwards.values():
            forward.stop()


if __name__ == "__main__":
    sys.exit(main())
