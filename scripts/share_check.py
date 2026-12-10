"""E2E verification for content-shared concurrent refreshes (task E11).

Scenario:
  1. Several keys point at byte-identical bodies (different generations).
     Concurrent warm refresh must transfer the shared complete body from the
     mirrors exactly once, while every key runs its own quorum ballot and keeps
     its own verification receipt.
  2. A misbehaving (truncating) first candidate fails over to candidates carried
     by the other keys' tickets; every ticket-holding key still completes and
     exactly one full body is transferred.
  3. The initiating refresh request detaches (short wait, client gone) while a
     slow shared transfer is in flight; peer keys with valid tickets complete.
  4. A key that only has a single mirror (no quorum ticket) can never attach to
     the shared body: it stays 404/503 and has no receipt, even though the blob
     is on disk from a legitimate key.

Run:
  go build -trimpath -o /tmp/cachequorum ./cmd/cachequorum
  python3 -B scripts/share_check.py --binary /tmp/cachequorum
"""

import argparse
import hashlib
import json
import random
import sys
import time
from contextlib import closing

from lab import Lab, exchange, sha


def wait_idle(lab, timeout=30.0):
    end = time.monotonic() + timeout
    last = None
    while time.monotonic() < end:
        state = lab.status()["refresh"]
        last = state
        if state["running"] == 0 and state["pending"] == 0:
            return state
        time.sleep(0.02)
    raise AssertionError(f"cache did not drain: {last}")


def mirror_get_series(lab):
    """Return {mirror: {outcome: [count, bytes]}} for artifact GET metrics."""
    out = {}
    for name, peer in lab.mirrors.items():
        lines = peer.call("GET", "/control/metrics").require(200).json()["series"]
        rows = {}
        for line in lines:
            if line["group"] == "mirror" and line["name"] == "GET":
                rows[line["outcome"]] = [line["count"], line["bytes"]]
        out[name] = rows
    return out


def get_delta(before, after):
    """Aggregate GET count/bytes deltas across mirrors, by outcome."""
    delta = {}
    for name in after:
        for outcome, (count, nbytes) in after[name].items():
            b_count, b_bytes = before.get(name, {}).get(outcome, [0, 0])
            d = delta.setdefault(outcome, [0, 0])
            d[0] += count - b_count
            d[1] += nbytes - b_bytes
    return delta


def cache_events(lab, kind, limit=500):
    resp = lab.cache.call("GET", f"/ops/events?kind={kind}&limit={limit}")
    resp.require(200)
    return resp.json()["items"]


def force_verified(lab, key, wait_ms=20000):
    resp = lab.cache.call("POST", f"/ops/refresh/{key}?wait_ms={wait_ms}&force=true")
    resp.require(200)
    reply = resp.json()
    result = reply.get("result") or {}
    assert result.get("code") == "verified", (key, reply)
    return result["version"]


def check_receipts_and_reads(lab, entries, body, digest):
    """entries: [(key, generation, sources)]."""
    objects_dir = lab.root / "cache" / "cache" / "objects"
    target = objects_dir / (digest + ".blob")
    assert target.is_file(), f"shared object missing: {target}"
    assert target.stat().st_size == len(body)
    # Content addressing stores exactly one physical file per body digest.
    assert len(list(objects_dir.glob(digest + "*.blob"))) == 1
    with closing(lab.cache.connection()) as conn:
        for key, generation, sources in entries:
            head = lab.root / "cache" / "cache" / "catalog" / key / "head.json"
            assert head.is_file(), f"missing receipt for {key}: {head}"
            record = json.loads(head.read_text(encoding="utf-8"))
            version = record["version"]
            assert record["format"] == 1
            assert version["key"] == key, version
            assert version["generation"] == generation, version
            assert version["sha256"] == digest, version
            assert version["size"] == len(body), version
            assert version["sources"] == sources, version
            assert version["verified"], version
            response = exchange(conn, "GET", f"/v1/artifacts/{key}?mode=cached")
            response.require(200)
            assert response.data == body, (key, len(response.data), len(body))
            assert response.headers["x-cq-generation"] == str(generation), response.headers
            assert response.headers["x-cq-sha256"] == digest, response.headers
            assert response.headers["x-cq-sources"] == ",".join(sources), response.headers
            assert response.headers["x-cq-verified"], response.headers


def exercise(lab):
    rng = random.Random("cachequorum-e11-share-check")

    # Generous internal fetch budget and a wide worker pool; keep bodies fresh
    # so cached reads are served from the receipts installed by the burst.
    lab.policy({
        "fresh_ms": 600_000, "stale_ms": 3_600_000, "probe_ms": 2000,
        "fetch_ms": 20_000, "retry_ms": 0, "workers": 8, "pending": 64,
    })

    # ------------------------------------------------------------------
    # Phase 1: identical body under three keys with DIFFERENT generations.
    # ------------------------------------------------------------------
    body1 = rng.randbytes(1 << 20)  # 1 MiB
    digest1 = sha(body1)
    keys1 = [("share-alpha", 1), ("share-beta", 2), ("share-gamma", 3)]
    sources_all = ["ash", "birch", "cedar"]
    for key, generation in keys1:
        for name in sources_all:
            lab.publish(name, key, generation, body1)

    # Slow every chunked transfer so the concurrent jobs overlap inside one
    # shared download window.
    for name in sources_all:
        lab.profile(name, "ready", chunk_delay_ms=6)

    before1 = mirror_get_series(lab)
    warm = lab.cache.call("POST", "/ops/warm", {"keys": [k for k, _ in keys1]})
    warm.require(202)
    idle1 = wait_idle(lab, timeout=30)
    after1 = mirror_get_series(lab)
    delta1 = get_delta(before1, after1)

    get_ok = delta1.get("ok", [0, 0])
    get_all_count = sum(v[0] for v in delta1.values())
    get_all_bytes = sum(v[1] for v in delta1.values())
    print(f"[phase1] GET deltas by outcome={delta1} idle={idle1['running']}/{idle1['pending']}")
    assert get_ok[0] == 1, f"expected exactly one successful full GET, got {delta1}"
    assert get_ok[1] == len(body1), f"expected {len(body1)} transferred bytes, got {get_ok}"
    assert get_all_count == 1, f"expected exactly one GET attempt, got {delta1}"
    assert get_all_bytes == len(body1), f"unexpected transfer bytes {get_all_bytes}"

    joins = cache_events(lab, "share-join")
    join_keys = {e["key"] for e in joins if e.get("detail") == digest1}
    assert join_keys == {k for k, _ in keys1}, join_keys
    completes = [e for e in cache_events(lab, "share-complete")
                 if e.get("bytes") == len(body1) and e["outcome"] == "verified"]
    assert len(completes) == 1, completes
    origin_ok = [e for e in cache_events(lab, "origin-get")
                 if e["outcome"] == "ok" and e.get("bytes") == len(body1)]
    assert len(origin_ok) == 1, origin_ok

    # Each key independently re-validates through its own ballot and keeps
    # its own receipt with its own generation and source list.
    for key, generation in keys1:
        version = force_verified(lab, key)
        assert version["generation"] == generation, version
        assert version["sha256"] == digest1, version
        assert version["sources"] == sources_all, version
    check_receipts_and_reads(lab, [(k, g, sources_all) for k, g in keys1], body1, digest1)
    assert len(list((lab.root / "cache" / "cache" / "objects").glob("*.blob"))) == 1
    print("[phase1] PASS: one shared transfer, three independent tickets/receipts")

    # ------------------------------------------------------------------
    # Phase 2: truncating first candidate fails over to other tickets' sources.
    # ------------------------------------------------------------------
    for name in sources_all:
        lab.profile(name)  # reset profiles to plain ready
    body2 = rng.randbytes(512 << 10)  # 512 KiB
    digest2 = sha(body2)
    keys2 = [("fail-init", 1), ("fail-peer", 1)]
    for key, generation in keys2:
        for name in sources_all:
            lab.publish(name, key, generation, body2)

    # ash serves a truncated body for GETs (HEAD metadata stays intact, so every
    # key still holds three valid tickets). Slow the two healthy mirrors' HEAD
    # responses so ash's fast vote is ordered first by the coordinator.
    lab.profile("ash", "truncate", cut_bytes=64)
    lab.profile("birch", "ready", header_delay_ms=150)
    lab.profile("cedar", "ready", header_delay_ms=150)

    before2 = mirror_get_series(lab)
    lab.cache.call("POST", "/ops/warm", {"keys": [k for k, _ in keys2]}).require(202)
    wait_idle(lab, timeout=30)
    after2 = mirror_get_series(lab)
    delta2 = get_delta(before2, after2)
    print(f"[phase2] GET deltas by outcome={delta2}")

    ok2 = delta2.get("ok", [0, 0])
    assert ok2[0] == 1 and ok2[1] == len(body2), f"failover must yield one full transfer: {delta2}"
    truncated = delta2.get("truncated", [0, 0])
    assert truncated[0] >= 1 and truncated[1] > 0, f"expected truncation attempts: {delta2}"
    for key, _ in keys2:
        version = force_verified(lab, key)
        assert version["sha256"] == digest2 and version["sources"] == sources_all, version
    check_receipts_and_reads(lab, [(k, 1, sources_all) for k, _ in keys2], body2, digest2)
    print("[phase2] PASS: failed first candidate did not block ticket-holding keys")

    # ------------------------------------------------------------------
    # Phase 3: initiating request detaches mid-transfer; peers complete.
    # ------------------------------------------------------------------
    for name in sources_all:
        lab.profile(name)
    body3 = rng.randbytes(2 << 20)  # 2 MiB
    digest3 = sha(body3)
    keys3 = ["detach-init", "detach-peer-a", "detach-peer-b"]
    for key in keys3:
        for name in sources_all:
            lab.publish(name, key, 1, body3)
    for name in sources_all:
        lab.profile(name, "ready", chunk_delay_ms=12)

    before3 = mirror_get_series(lab)
    # Initiator: only wait 50 ms for the job, then the operator request ends
    # (the HTTP client closes after reading the 202). The server-side job and
    # the hub-owned transfer are independent of this request context.
    initiator = lab.cache.call("POST", "/ops/refresh/detach-init?wait_ms=50&force=true")
    assert initiator.status in (200, 202), initiator.status
    # Give the initiator's ballot/join a head start, then enqueue the peers.
    time.sleep(0.15)
    lab.cache.call("POST", "/ops/warm", {"keys": ["detach-peer-a", "detach-peer-b"]}).require(202)

    saw_share = False
    end = time.monotonic() + 5
    while time.monotonic() < end:
        shares = lab.status()["refresh"].get("shares", [])
        if any(s.get("digest") == digest3 for s in shares):
            saw_share = True
            break
        time.sleep(0.01)
    assert saw_share, "status never exposed the active shared transfer"

    wait_idle(lab, timeout=30)
    after3 = mirror_get_series(lab)
    delta3 = get_delta(before3, after3)
    print(f"[phase3] GET deltas by outcome={delta3}; observed active share")
    ok3 = delta3.get("ok", [0, 0])
    assert ok3[0] == 1 and ok3[1] == len(body3), f"detached initiator scenario: {delta3}"
    for key in keys3:
        version = force_verified(lab, key)
        assert version["sha256"] == digest3 and version["generation"] == 1, version
    check_receipts_and_reads(lab, [(k, 1, sources_all) for k in keys3], body3, digest3)
    print("[phase3] PASS: initiator detachment left the shared transfer usable by peers")

    # ------------------------------------------------------------------
    # Phase 4: a key without a quorum ticket cannot freeload the shared blob.
    # ------------------------------------------------------------------
    for name in sources_all:
        lab.profile(name)
    body4 = rng.randbytes(256 << 10)
    digest4 = sha(body4)
    lab.publish("ash", "legit", 1, body4)
    lab.publish("birch", "legit", 1, body4)
    lab.publish("cedar", "legit", 1, body4)
    # moocher's identical body exists on exactly one mirror: no quorum ticket.
    lab.publish("ash", "moocher", 1, body4)

    lab.cache.call("POST", "/ops/warm", {"keys": ["legit", "moocher"]}).require(202)
    wait_idle(lab, timeout=30)

    legit = force_verified(lab, "legit")
    assert legit["sha256"] == digest4 and legit["sources"] == sources_all, legit
    check_receipts_and_reads(lab, [("legit", 1, sources_all)], body4, digest4)

    moocher = lab.cache.call("POST", "/ops/refresh/moocher?wait_ms=20000&force=true").require(200).json()
    assert moocher["result"]["code"] == "no-quorum", moocher
    cached = lab.cache.call("GET", "/v1/artifacts/moocher?mode=cached")
    assert cached.status == 404, (cached.status, cached.data[:200])
    fresh = lab.cache.call("GET", "/v1/artifacts/moocher?mode=fresh&wait_ms=2000")
    assert fresh.status == 503, (fresh.status, fresh.data[:200])
    catalog = lab.cache.call("GET", "/v1/catalog?prefix=moocher&limit=50").require(200).json()
    assert catalog["items"] == [], catalog
    assert not (lab.root / "cache" / "cache" / "catalog" / "moocher").exists()
    # The shared content object itself is present (legit paid for it)...
    assert (lab.root / "cache" / "cache" / "objects" / (digest4 + ".blob")).is_file()
    print("[phase4] PASS: ticketless moocher denied despite shared blob on disk")

    summary = {
        "phase1_get": delta1, "phase2_get": delta2, "phase3_get": delta3,
        "digests": [digest1[:12], digest2[:12], digest3[:12], digest4[:12]],
    }
    print("SHARE_CHECK_OK " + json.dumps(summary, sort_keys=True))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True)
    args = parser.parse_args()
    with Lab(args.binary) as lab:
        exercise(lab)


if __name__ == "__main__":
    try:
        main()
    except Exception:
        print("SHARE_CHECK_FAILED", file=sys.stderr)
        raise
