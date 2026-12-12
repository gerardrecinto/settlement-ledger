#!/usr/bin/env python3
"""Second, independent check of a stream run.

Reads the SQLite file the Go ingest wrote and recomputes, from the stored rows alone, what the
sender's manifest promised: event count, last sequence number, no gaps, the sum of fingerprints
and the sum of amounts. It shares no code with the Go side except the written definition of
the fingerprint, so a bug in one implementation shows up as a disagreement.

    python3 tools/audit.py ledger.db [--window 2026-12-11]

Exit status: 0 when every partition matches its manifest, 2 when the audit agrees with the Go
side but some partitions were closed with exceptions (rows really are missing), 1 when the two
disagree or a charge was billed twice.
"""
import argparse
import sqlite3
import sys

M = (1 << 64) - 1


def mix(x):
    x &= M
    x ^= x >> 30
    x = (x * 0xBF58476D1CE4E5B9) & M
    x ^= x >> 27
    x = (x * 0x94D049BB133111EB) & M
    x ^= x >> 31
    return x


def fingerprint(part, seq, sub, period, amount):
    h = mix((part << 48) ^ seq)
    h = mix(h ^ ((sub << 32) | period))
    return mix(h ^ (amount & M))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("db")
    ap.add_argument("--window", help="UTC day to audit (default: every manifest in the file)")
    a = ap.parse_args()
    try:
        con = sqlite3.connect(f"file:{a.db}?mode=ro", uri=True)
        q = "SELECT win, partition, count, last_seq, fp_sum, amount_sum, status FROM manifests"
        args = ()
        if a.window:
            q += " WHERE win = ?"
            args = (a.window,)
        manifests = con.execute(q + " ORDER BY win, partition", args).fetchall()
    except sqlite3.Error as e:
        sys.exit(f"cannot read {a.db}: {e}\nrun: settlement-ledger -db {a.db} stream")
    if not manifests:
        sys.exit("no manifests found; run the stream command first")

    bad = 0
    open_exceptions = 0
    for win, part, count, last_seq, fp_sum, amount_sum, status in manifests:
        n = fp = amt = mx = 0
        for seq, sub, period, amount in con.execute(
            "SELECT seq, sub, period, amount FROM raw_events WHERE partition = ?", (part,)
        ):
            n += 1
            fp = (fp + fingerprint(part, seq, sub, period, amount)) & M
            amt += amount
            mx = max(mx, seq)
        problems = []
        if n != count:
            problems.append(f"count {n} != manifest {count}")
        if mx != last_seq:
            problems.append(f"last seq {mx} != manifest {last_seq}")
        if fp != int(fp_sum):
            problems.append("fingerprint sum differs")
        if amt != amount_sum:
            problems.append(f"amount sum {amt} != manifest {amount_sum}")
        # Go said "complete" or "healed" only if all of the above hold, so a mismatch here is a bug somewhere.
        if status != "exception" and problems:
            problems.append(f"Go reported {status}")
        if status == "exception" and not problems:
            problems.append("Go reported an exception but the rows match the manifest")
        elif status == "exception":
            open_exceptions += 1
            print(f"EXCEPTION {win} partition {part}: " + "; ".join(problems) + " (matches what Go reported)")
            continue
        if problems:
            bad += 1
            print(f"FAIL {win} partition {part}: " + "; ".join(problems))

    dup = con.execute("SELECT count(*) FROM (SELECT 1 FROM charges GROUP BY sub, period HAVING count(*) > 1)").fetchone()[0]
    raw, charges = con.execute("SELECT (SELECT count(*) FROM raw_events), (SELECT count(*) FROM charges)").fetchone()
    if dup:
        bad += 1
        print(f"FAIL {dup} subscriptions billed twice for one month")
    print(f"{len(manifests)} partitions audited, {raw} raw events, {charges} charges, {raw - charges} producer retries skipped")
    if bad:
        print(f"AUDIT FAILED: {bad} problem(s)")
        sys.exit(1)
    if open_exceptions:
        print(f"AUDIT AGREES WITH THE INGEST: {open_exceptions} partition(s) are provably incomplete and listed as exceptions")
        sys.exit(2)
    print("AUDIT PASSED: every manifest matches the stored rows")


if __name__ == "__main__":
    main()
