import test from "node:test";
import assert from "node:assert/strict";
import { tally, proofs, budgetUsed } from "./model.js";

const report = {
  published: 100, delivered: 108, unique_received: 98, duplicates_dropped: 10, charges: 96, retry_charges_skipped: 2,
  partitions: [
    { status: "complete", missing_final: [] },
    { status: "healed", missing_final: [] },
    { status: "exception", missing_final: [{ From: 5, To: 6 }] },
  ],
};

test("tally counts partitions by status", () => {
  assert.deepEqual(tally(report), { complete: 1, healed: 1, exception: 1 });
});

test("every equation holds when the numbers add up", () => {
  assert.ok(proofs(report).every((p) => p.ok));
});

test("an equation fails when an event is unaccounted for", () => {
  const bad = { ...report, unique_received: 97 };
  assert.ok(proofs(bad).some((p) => !p.ok));
});

test("budget used is capped at one", () => {
  assert.equal(budgetUsed(10), 10 / 10800);
  assert.equal(budgetUsed(99999), 1);
});
