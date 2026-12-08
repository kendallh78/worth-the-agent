"""Run the offline benchmark and check scoring, isolation, and budget enforcement."""

from churn_lab import BUDGETS, COST, DEV, TEST, diagnostic, investigate, materialize, run

assert not ({case[2:] for case in TEST} & set(DEV))
results = run()
rows = results["cases"]
assert len(rows) == len(TEST) * len(BUDGETS) * 3
assert len({(r["case_id"], r["budget"], r["strategy"]) for r in rows}) == len(rows)
assert all(sum(COST[t] for t in r["tool_calls"]) == r["budget_used"] <= r["budget"] for r in rows)
assert all(not r["false_clear"] for r in rows)
full = [r for r in rows if r["strategy"] == "run_all" and r["budget"] == max(BUDGETS)]
assert len(full) == len(TEST) and all(r["full_pass"] for r in full)
assert all(len(r["tool_calls"]) == 3 for r in full)
assert all(r["evidence_requests"] for r in full if r["expected"]["finding"] == "inconclusive")
for recipe in TEST:
    public, packet, signals, expected = materialize(recipe)
    assert "issues" not in public and "finding" not in public
    measured = {t for t in COST if diagnostic(t, public, packet, signals)["status"] == "violation"}
    assert measured == set(expected["issues"])
    sample = investigate(public, packet, signals, lambda *args: "bad-tool", 3, agent=True)
    assert sample["invalid_actions"] == 1 and sample["budget_used"] == 0 and sample["model_calls"] == 1
print("OK: 108 deterministic and supervised case-budget runs, full-budget reference, missing evidence, and rejected invalid tool choices.")
