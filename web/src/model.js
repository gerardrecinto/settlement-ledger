// Pure functions the board uses, kept apart from React so they can be tested with node --test.

export function tally(report) {
  const by = { complete: 0, healed: 0, exception: 0 };
  for (const p of report.partitions) by[p.status] = (by[p.status] || 0) + 1;
  return by;
}

// The three equations a reviewer checks by eye. Each returns whether it holds.
export function proofs(r) {
  const retries = r.retry_charges_skipped ?? 0;
  const charges = r.charges ?? 0;
  const missing = r.partitions.reduce(
    (n, p) => n + (p.missing_final || []).reduce((m, g) => m + (g.To - g.From + 1), 0),
    0
  );
  return [
    { label: "published = unique received + still missing", left: r.published, right: r.unique_received + missing, ok: r.published === r.unique_received + missing },
    { label: "delivered = unique received + duplicates dropped", left: r.delivered, right: r.unique_received + r.duplicates_dropped, ok: r.delivered === r.unique_received + r.duplicates_dropped },
    { label: "charges billed + producer retries skipped = unique received", left: charges + retries, right: r.unique_received, ok: charges + retries === r.unique_received },
  ];
}

// How much of the time budget the run used. The budget is the gap between the window ending
// (midnight UTC) and the revenue deadline (05:00 UTC), here always 5 hours.
export function budgetUsed(seconds, hours = 5) {
  return Math.min(1, seconds / (hours * 3600));
}
