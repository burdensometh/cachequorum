"""Exercise public control and two independent long-lived read connections."""

import argparse
from contextlib import closing
import json
from threading import Event, Thread

from lab import Lab, artifact, eventually, exchange, verify_body


def exercise(lab):
    key = "release-core"
    one, two = artifact(key, 1), artifact(key, 2, 160 << 10)
    for name in lab.mirrors:
        lab.publish(name, key, 1, one)
    config = lab.policy({"fresh_ms": 500, "stale_ms": 18000, "retry_ms": 480})
    deps = lab.cache.call("GET", "/ops/dependencies").require(200).json()
    pids = {d["health"]["pid"] for d in deps}
    assert len(pids) == 3 and lab.cache.pid not in pids
    with closing(lab.cache.connection()) as original:
        first = lab.read(original, key, "?mode=fresh")
        verify_body(first, one, 1)
        assert first.headers["x-cq-freshness"] == "fresh"
        first_verified = first.headers["x-cq-verified"]
        connection = first.headers["x-cq-connection"]
        original_sock = original.sock
        unchanged = exchange(original, "GET", f"/v1/artifacts/{key}?mode=cached",
                             headers={"If-None-Match": first.headers["etag"]})
        assert unchanged.status == 304
        part = exchange(original, "GET", f"/v1/artifacts/{key}?mode=cached", headers={"Range": "bytes=7-29"})
        assert part.status == 206 and part.data == one[7:30], part
        for name in lab.mirrors:
            lab.profile(name, "offline")
        until = Event()
        readers = []
        errors = []

        def follow():
            try:
                with closing(lab.cache.connection()) as other:
                    while not until.is_set():
                        response = lab.read(other, key, "?mode=cached")
                        response.require(200)
                        readers.append((response.headers["x-cq-connection"], response.headers["x-cq-generation"]))
                        until.wait(0.025)
            except BaseException as exc:
                errors.append(exc)

        worker = Thread(target=follow)
        worker.start()
        try:
            eventually(lambda: lab.cache.call("GET", f"/ops/decision/{key}").json()["local_choice"] == "stale")
            assert lab.refresh(key)["code"] == "no-quorum"
            lab.profile("ash")
            lab.publish("birch", key, 2, two)
            lab.publish("cedar", key, 2, two)
            lab.profile("birch")
            assert lab.refresh(key)["code"] == "no-quorum"
            stale = lab.read(original, key)
            verify_body(stale, one, 1)
            assert stale.headers["x-cq-freshness"] == "stale"
            assert stale.headers["x-cq-verified"] == first_verified
            unavailable = lab.read(original, key, "?mode=fresh&min_generation=2").require(503)
            assert unavailable.json()["code"] == "freshness-unavailable"
            newer = lab.policy({"fresh_ms": 2300, "retry_ms": 800})
            lab.profile("cedar")
            assert lab.refresh(key)["code"] == "verified"
            final = lab.read(original, key, "?mode=fresh&min_generation=2")
            verify_body(final, two, 2)
            assert final.headers["x-cq-freshness"] == "fresh"
            assert final.headers["x-cq-sources"] == "birch,cedar"
            assert int(final.headers["x-cq-policy"]) == newer["revision"] > config["revision"]
            assert final.headers["x-cq-connection"] == connection and original.sock is original_sock
            assert int(final.headers["x-cq-pid"]) == lab.cache.pid
            eventually(lambda: any(gen == "2" for _, gen in readers))
        finally:
            until.set()
            worker.join(8)
        assert not worker.is_alive() and not errors, errors
        assert len({cid for cid, _ in readers}) == 1 and readers[0][0] != connection
        assert {"1", "2"} <= {gen for _, gen in readers}

    cached = lab.root / "cache" / "cache" / "objects"
    assert len(list(cached.glob("*.blob"))) == 2
    compared = lab.cache.call("GET", "/ops/origins").require(200).json()
    assert compared["complete"] and compared["rows"][0]["origin_state"] == "generation-divergence", compared

    # Phase 1: a preview is read-only and names every receipt and body
    # this run would remove, plus a token that pins the observed state.
    sweep_query = {"keep": 1, "min_age_ms": 0}
    preview = lab.cache.call("POST", "/ops/sweep", sweep_query).require(200).json()
    assert preview["state_token"], preview
    assert preview["report"]["removed_objects"] == 0, preview
    assert preview["report"]["reclaimable_objects"] == 1, preview
    assert len(preview["receipts"]) == 1 and len(preview["objects"]) == 1, preview
    assert preview["objects"][0]["bytes"] == len(one), preview
    assert len(list(cached.glob("*.blob"))) == 2, "preview must not touch the disk"

    # A commit echoes the token and the exact approved removal lists.
    sweep = lab.cache.call("POST", "/ops/sweep", {
        **sweep_query, "commit": True, "state_token": preview["state_token"],
        "receipts": preview["receipts"], "objects": preview["objects"],
    }).require(200).json()
    assert sweep["removed_objects"] == 1 and len(list(cached.glob("*.blob"))) == 1, sweep

    # The old token is now spent: reusing it must ask for a new preview
    # instead of deleting a partial set against changed state.
    stale = lab.cache.call("POST", "/ops/sweep", {
        **sweep_query, "commit": True, "state_token": preview["state_token"],
        "receipts": preview["receipts"], "objects": preview["objects"],
    }).require(409).json()
    assert stale["code"] == "conflict" and len(list(cached.glob("*.blob"))) == 1, stale

    io = lab.cache.call("GET", "/ops/io").require(200).json()
    assert io["pid"] == lab.cache.pid and io["io"]["syscr"] > 0
    counts = lab.mirror_stats()
    assert sum(m["GET"][1] for m in counts.values()) == len(one) + len(two), counts
    print(json.dumps({"pid": lab.cache.pid, "mirror_pids": sorted(pids), "connection": connection,
                      "old_verified": first_verified, "new_generation": 2, "policy": newer["revision"],
                      "read_samples": len(readers), "origins": counts, "stored_objects": 1, "proc_io": io["io"]},
                     sort_keys=True))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True)
    args = parser.parse_args()
    with Lab(args.binary) as lab:
        exercise(lab)


if __name__ == "__main__":
    main()
