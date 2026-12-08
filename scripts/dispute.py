"""End-to-end exercise for same-generation mirror byte disputes (S02).

Mirrors first agree on generation 1 and the cache serves it on a long-lived
reader connection. The mirrors then publish *different* bytes for generation
2 (the smoke.py offline/online rhythm). The cache must quarantine generation
2: reads targeting it and conditional reads naming its ETags receive 409,
while the earlier verified generation 1 is still served as an explicitly
marked old generation. A later consensus generation 3 restores fresh reads
on the original connection; an independent cached reader never sees the
disputed generation.

Run after building:

    go build -trimpath -o /tmp/cachequorum ./cmd/cachequorum
    python3 -B scripts/dispute.py --binary /tmp/cachequorum
"""

import argparse
import sys
from contextlib import closing
from pathlib import Path
from threading import Event, Thread

sys.path.insert(0, str(Path(__file__).resolve().parent))

from lab import Lab, artifact, exchange, eventually, sha  # noqa: E402

KEY = "release-core"


def cq_etag(generation, data):
    return f'"cq-{generation}-{sha(data)}"'


def exercise(lab):
    one = artifact(KEY, 1)
    gen2_birch = b"BIRCH-GEN2-" + artifact(KEY, 2)[:4000]
    gen2_cedar = b"CEDAR-GEN2-" + artifact(KEY, 99)[:4000]
    assert sha(gen2_birch) != sha(gen2_cedar)
    three = artifact(KEY, 3, 160 << 10)

    for name in lab.mirrors:
        lab.publish(name, KEY, 1, one)
    config = lab.policy({"fresh_ms": 500, "stale_ms": 18000, "retry_ms": 480})

    with closing(lab.cache.connection()) as original:
        first = lab.read(original, KEY, "?mode=fresh")
        assert first.status == 200 and first.data == one, first.status
        assert first.headers["x-cq-generation"] == "1"
        assert first.headers["x-cq-freshness"] == "fresh", first.headers
        first_verified = first.headers["x-cq-verified"]
        connection = first.headers["x-cq-connection"]
        original_sock = original.sock

        unchanged = exchange(original, "GET", f"/v1/artifacts/{KEY}?mode=cached",
                             headers={"If-None-Match": first.headers["etag"]})
        assert unchanged.status == 304, unchanged.status
        part = exchange(original, "GET", f"/v1/artifacts/{KEY}?mode=cached",
                        headers={"Range": "bytes=7-29"})
        assert part.status == 206 and part.data == one[7:30], part.status

        for name in lab.mirrors:
            lab.profile(name, "offline")
        until = Event()
        readers = []
        errors = []

        def follow():
            try:
                with closing(lab.cache.connection()) as other:
                    while not until.is_set():
                        resp = lab.read(other, KEY, "?mode=cached")
                        if resp.status != 200:
                            errors.append((resp.status, resp.data[:120]))
                            return
                        readers.append((resp.headers["x-cq-connection"],
                                         resp.headers["x-cq-generation"],
                                         resp.headers.get("x-cq-freshness")))
                        until.wait(0.025)
            except BaseException as exc:  # noqa: BLE001
                errors.append(repr(exc))

        worker = Thread(target=follow)
        worker.start()
        try:
            eventually(lambda: lab.cache.call("GET", f"/ops/decision/{KEY}").json()["local_choice"] == "stale")
            assert lab.refresh(KEY)["code"] == "no-quorum"

            lab.profile("ash")
            # Different same-generation bytes published while origin profiles
            # gate only /origin reads; control publication stays available.
            lab.publish("birch", KEY, 2, gen2_birch)
            lab.publish("cedar", KEY, 2, gen2_cedar)
            lab.profile("birch")
            assert lab.refresh(KEY)["code"] == "no-quorum"

            lab.profile("cedar")
            dispute_result = lab.refresh(KEY)
            assert dispute_result["code"] == "generation-disputed", dispute_result

            disputes = lab.cache.call("GET", "/ops/disputes").require(200).json()["disputes"]
            mine = next((d for d in disputes if d["key"] == KEY), None)
            assert mine is not None and mine["generation"] == 2, disputes

            # Ordinary read targeting the disputed generation: explicit 409.
            conflict = lab.read(original, KEY, "?mode=fresh&min_generation=2")
            assert conflict.status == 409, (conflict.status, conflict.data[:200])
            assert conflict.json()["code"] == "generation-disputed", conflict.data
            assert conflict.headers["x-cq-disputed-generation"] == "2", conflict.headers
            assert conflict.headers["x-cq-generation"] == "2"

            # Conditional reads naming either divergent ETag must not be 304
            # or return the disputed body.
            for variant in (gen2_birch, gen2_cedar):
                not_modified = exchange(original, "GET", f"/v1/artifacts/{KEY}",
                                        headers={"If-None-Match": cq_etag(2, variant)})
                assert not_modified.status == 409, (not_modified.status, not_modified.data[:160])
                assert not_modified.json()["code"] == "generation-disputed"
                if_match = exchange(original, "GET", f"/v1/artifacts/{KEY}",
                                    headers={"If-Match": cq_etag(2, variant)})
                assert if_match.status == 409, (if_match.status, if_match.data[:160])
            head_conflict = exchange(original, "HEAD", f"/v1/artifacts/{KEY}",
                                     headers={"If-None-Match": cq_etag(2, gen2_birch)})
            assert head_conflict.status == 409, head_conflict.status

            # Degraded reads keep serving the earlier verified generation,
            # explicitly marked as the old generation under the dispute.
            stale = lab.read(original, KEY)
            assert stale.status == 200 and stale.data == one, (stale.status, len(stale.data))
            assert stale.headers["x-cq-generation"] == "1"
            assert stale.headers["x-cq-freshness"] == "old-generation", stale.headers
            assert stale.headers["x-cq-disputed-generation"] == "2"
            assert stale.headers["x-cq-verified"] == first_verified

            cached = lab.read(original, KEY, "?mode=cached")
            assert cached.status == 200 and cached.data == one
            assert cached.headers["x-cq-freshness"] == "old-generation"
            assert cached.headers["x-cq-verified"] == first_verified

            # A conditional on the actually served old generation still works.
            old_unchanged = exchange(original, "GET", f"/v1/artifacts/{KEY}?mode=cached",
                                    headers={"If-None-Match": first.headers["etag"]})
            assert old_unchanged.status == 304, old_unchanged.status
            assert old_unchanged.headers.get("x-cq-freshness") == "old-generation"

            origins = lab.cache.call("GET", "/ops/origins").require(200).json()
            row = next(r for r in origins["rows"] if r["key"] == KEY)
            assert row["origin_state"] == "digest-divergence", row["origin_state"]

            events = lab.cache.call(
                "GET", f"/ops/events?kind=dispute&key={KEY}&limit=100").require(200).json()
            assert ("detected", 2) in [(e.get("outcome"), e.get("generation")) for e in events["items"]]

            # A higher generation with consensus and verified body recovers.
            newer = lab.policy({"fresh_ms": 2300, "retry_ms": 800})
            for name in lab.mirrors:
                lab.publish(name, KEY, 3, three)
            recovered = lab.refresh(KEY)
            assert recovered["code"] == "verified", recovered
            assert recovered["version"]["generation"] == 3
            assert recovered["version"]["sources"] == ["ash", "birch", "cedar"]

            remaining = lab.cache.call("GET", "/ops/disputes").require(200).json()["disputes"]
            assert not [d for d in remaining if d["key"] == KEY], remaining

            final = lab.read(original, KEY, "?mode=fresh&min_generation=3")
            assert final.status == 200 and final.data == three, (final.status, len(final.data))
            assert final.headers["x-cq-generation"] == "3"
            assert final.headers["x-cq-freshness"] == "fresh", final.headers
            assert final.headers["x-cq-sources"] == "ash,birch,cedar"
            assert "x-cq-disputed-generation" not in final.headers
            assert int(final.headers["x-cq-policy"]) == newer["revision"] > config["revision"]
            assert final.headers["x-cq-connection"] == connection
            assert original.sock is original_sock, "original connection must stay alive"
            assert int(final.headers["x-cq-pid"]) == lab.cache.pid

            eventually(lambda: any(gen == "3" for _, gen, _ in readers))
        finally:
            until.set()
            worker.join(8)

        assert not worker.is_alive() and not errors, errors
        assert len({cid for cid, _, _ in readers}) == 1 and readers[0][0] != connection
        generations = {gen for _, gen, _ in readers}
        assert {"1", "3"} <= generations, generations
        assert "2" not in generations, generations
        assert any(freshness == "old-generation" for _, _, freshness in readers)

    print("DISPUTE_SCENARIO_OK", {"reader_samples": len(readers), "generations": sorted(generations)})


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True)
    args = parser.parse_args()
    with Lab(args.binary) as lab:
        exercise(lab)


if __name__ == "__main__":
    main()
