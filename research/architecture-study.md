# When is an agent worth the complexity?

Evaluation Integrity Lab compares architectures for investigating ML evaluations. The operating decision depends on how predictable the checks are, what evidence is available, and what extra accuracy or coverage costs.

**Portfolio conclusion.** We investigated when agents are worth using. Simpler alternatives performed better across these tested conditions. The experiments have yet to identify a workload where LangGraph provides a net benefit over the strongest baseline.

| Workflow | Research question | Evidence |
| --- | --- | --- |
| Known diagnostic workflow | Is there value in choosing among three inexpensive checks? | Completed on Backblaze. Q2 run-all passed 12/12 with all three checks, versus 9/12 for the hybrid LangGraph response contract. Protocol-aware rules led at one call. |
| Conditional investigation | Does the right next check depend on what earlier evidence reveals? | KKBox pilot completed. With five points, branching rules passed 10/12, the logistic router and LangGraph passed 8/12 each, and run-all passed 6/12. The packets use real aggregates plus injected controls. |
| Ambiguous or incomplete evidence | Who requests useful evidence or abstains when the cause is unresolved? | Planned as a stress-test slice within the churn experiment. |

The Backblaze logistic regression predicts drive failure. Its investigator audits how that prediction was evaluated. Keep the distinction between a predictive model and a diagnostic routing policy. For a predictive task with stable inputs and labels, a straightforward supervised model is a sensible candidate. When choosing the next check can also be learned from past audits, include a small supervised router if there are enough independent training examples.

## Conditional investigation · subscription churn

The completed pilot uses a matched real-data KKBox leakage experiment and constructed audit packets. The supervised router trains on synthetic development cases. For independent validation, add new scenario families with controlled provenance. Version its generation rules and expected diagnoses. Present a common symptom, such as strong overall validation performance coupled with poor retention alert coverage. Across cases, create different underlying causes, such as a changed cancellation-feed delay, leaked future activity, or a threshold that suppresses alerts in one segment. Make the appropriate follow-up depend on an observed check result. Ambiguous cases should include a plausible decoy or withheld evidence and support a specific evidence request or an inconclusive answer.

Compare architectures on one shared evidence interface and tool menu:

| Architecture | Operating policy |
| --- | --- |
| Run-all | Execute every affordable diagnostic in a fixed order and report evidence-backed findings. Keep a full-check reference even when it exceeds a constrained comparison budget. |
| Protocol-aware rules | Use a versioned decision tree that branches on actual diagnostic results. Review its coverage on development cases before freezing it. |
| Supervised router, if enough labeled traces exist | Estimate which diagnostic to run next from available structured signals. Use a simple model, such as logistic regression, and a deterministic evidence grader. Train only on development cases and hold out related scenario families together. |
| LangGraph | Choose the next check and return a grounded conclusion under the same tool and budget constraints. |
| Rules with agent escalation, optional | Run mandatory checks and escalate only on a prespecified combination of conflicting or missing evidence. Record how often the agent runs. |

### What would justify deployment

- Preregister the deployment question, budgets, and decision thresholds before scoring the held-out cases. Keep case templates, random seeds, labels, and routing logic versioned.
- Give every strategy the same starting information, tool access, and budget. Include realistic diagnostic costs when checking everything is impractical. Clearly label simulated costs and report them separately from measured runtime and model invocations.
- Score supported diagnoses, useful partial findings, safe abstention or evidence requests, false clears, and first useful tool choice. Report supported findings per unit of budget and case-level uncertainty. Preserve format errors separately from evidence errors.
- Prefer the simplest architecture that meets the predeclared quality and reliability bar. Consider an agent only for slices where it adds enough supported findings or avoids enough expensive checks to justify the latency and operational complexity.

The [KKBox routing results](kkbox/kkbox-routing-results.md) establish the comparison for the first pilot. Keep its paced endpoint run separate from the earlier rate-limited run. Optional follow-ups are three to five repetitions on a small set of challenging KKBox cases, then a separate test of new failure mechanisms or cohorts. These answer repeatability and generalization questions respectively.

[Backblaze Q2 results](backblaze-q2-validation-results.md) · [Evaluation Review Room](casebook/index.html)
