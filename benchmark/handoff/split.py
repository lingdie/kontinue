"""Split one creation trace at actual stage boundaries. Times are milliseconds."""

import argparse
import csv
import json
from collections import defaultdict
from datetime import datetime
from pathlib import Path


def ts(s):
    return round(datetime.fromisoformat(s).timestamp() * 1e6)


def split(w):
    traces = defaultdict(lambda: defaultdict(list))
    for s in w["spans"]:
        traces[s["tid"]][s["name"]].append((ts(s["start"]), ts(s["end"])))
    for r in w["rows"]:
        spans = traces[r["tid"]]

        def one(name, spans=spans):
            (item,) = spans[name]
            return item

        def total(name, window=None, spans=spans):
            return (
                sum(
                    e - b
                    for b, e in spans[name]
                    if window is None or (window[0] <= b and e <= window[1])
                )
                / 1000
            )

        c, ce = one("apiserver.create_sandbox")
        p, pe = one("placement.select_and_claim_slot")
        h, he = one("hydrator.hydrate_slot")
        n, ne = one("runsc.restore")
        assert c <= p <= pe <= h <= n <= ne <= he <= ce
        assert (
            r["pool"] == "WARM_POOL" and r["arena"] == "L1_TMPFS" and not r["prepared"]
        )
        row = {
            "block": w["block"],
            "arm": w["arm"],
            "tid": r["tid"],
            "node": r["node"],
            "start_us": c,
            "ready": r["ready"],
            "command": round(r["ready"] - r["api"], 3),
            "before": (p - c) / 1000,
            "placement": (pe - p) / 1000,
            "gap": (h - pe) / 1000,
            "to_worker": (h - c) / 1000,
            "worker": (he - h) / 1000,
            "after": (ce - he) / 1000,
            "outside": round(r["api"] - (ce - c) / 1000, 3),
            "native": (ne - n) / 1000,
            "queue": total("hydrator.wait_native_restore"),
        }
        if spans.get("handoff.intent"):
            one("handoff.intent")
            reserve = one("handoff.reserve")
            send = one("handoff.send")
            recv = [e for _, e in spans["handoff.receive"] if send[0] <= e <= h]
            (received,) = recv
            assert reserve[1] <= pe <= send[0] <= received <= h
            row.update(
                claim_us=reserve[1],
                hydrate_us=h,
                native_us=n,
                claim_to_worker=(h - reserve[1]) / 1000,
                claim_return=(pe - reserve[1]) / 1000,
                transport=(received - send[0]) / 1000,
                admit=(h - received) / 1000,
                capacity=total("apiserver.wait_activation_capacity"),
            )
            for k in (
                "intent",
                "nodes",
                "lookup",
                "cold",
                "preview",
                "idle",
                "eligibility",
                "fence",
                "reserve",
                "save",
                "finish",
                "unlock",
                "send",
            ):
                row[k] = total("handoff." + k)
            for stage in ("intent", "fence", "save"):
                window = one("handoff." + stage)
                for op in (
                    "acquire",
                    "begin",
                    "advisory",
                    "template",
                    "snapshot",
                    "insert",
                    "commit",
                    "select",
                    "update",
                ):
                    row[stage + "_" + op] = total("db." + op, window)
            row["gap_other"] = round(
                row["gap"]
                - sum(
                    row[k] for k in ("save", "finish", "unlock", "transport", "admit")
                ),
                3,
            )
        yield row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("waves", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    seen = set()
    with args.waves.open() as src, args.output.open("w", newline="") as out:
        writer = None
        for line in src:
            w = json.loads(line)
            if w["block"] < 0:
                continue
            assert w["pool"] == [20, 20] and len(w["rows"]) == 16
            for r in w["rows"]:
                assert r["id"] not in seen
                seen.add(r["id"])
            for row in split(w):
                if writer is None:
                    writer = csv.DictWriter(out, fieldnames=row, lineterminator="\n")
                    writer.writeheader()
                writer.writerow(row)


if __name__ == "__main__":
    main()
