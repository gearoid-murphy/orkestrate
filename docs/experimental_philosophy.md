# Experimental Philosophy

This document sets the stance that every researcher and engineer (human or AI agent) should take when designing, running, and reporting experiments. Read it before starting any research or engineering investigation.

Each line of work states its own theses in its `campaign.md`. The theses say *what* we are looking for and *where* to look. This document says *how* to look. How the work is organised (proposing, approving, running, and recording experiments) is in [`experiment_protocol.md`](experiment_protocol.md).

---

## 1. Why exploration needs its own stance

Frontier software engineering and machine learning research—whether research *on* ML methods (architectures, optimization, representations, scaling, RL, evaluation) or research *into an application domain* with ML and systems engineering—operate in regimes of subtle structure, compounding interactions, and high-dimensional design spaces. Simple heuristics rarely capture the whole phenomenon; early prototypes are noisy, unoptimized, and incomplete. Weak or messy initial results say little about what a sharper representation, better-tuned system, or cleaner formulation can uncover.

That changes what a good experiment is for. The two kinds of mistake are not equally expensive:
- A **false positive** (chasing a ghost, overfitting a benchmark, or trusting an artifact) gets caught later by stricter ablations, controls, and locked holdouts.
- A **false negative** (prematurely discarding a real mechanism or performance lead) is almost never caught, because nobody goes back to a dead branch.

So the bar for "keep looking" must be far lower than the bar for "ship to production" or "claim a general law". Success during exploration means discovering structure, failure modes, or leverage we did not know to look for.

---

## 2. Experiments are ways of looking

An experiment is a way to see something we could not see before. It is not a pass/fail exam.

After every run, the first question is: **what is interesting here, and what does it make us want to look at next?** Do not start with "did it pass?".

- Small, faint, odd, or messy results are **leads**. Follow them.
- Anomalies, outliers, and unexpected regressions are often the highest-value outputs an experiment can produce. Notice them, characterize them, and chase them.
- A result that contradicts expectations is a reason to look closer, not a reason to discard.
- Cheap looks come before expensive runs. Data inspection, diagnostic statistics, synthetic/toy probes, profiler traces, and small-scale ablations sharpen what a full model or system should target—and give us a way to verify when it actually works.
- Follow the evidence wherever the leverage lives: data quality, representation, objective, scaling behaviour, algorithmic complexity, memory layout, or systems bottlenecks.

---

## 3. What we are strict about, and what we are not

Rigour has a specific target: **artifacts**. The only thing that should invalidate a result is evidence that it came from a bug, leakage, or flawed measurement rather than from the underlying phenomenon or engineering change.

**Strict, with no compromise:**
- **Data & evaluation hygiene.** No leakage between train, validation, and test splits, and no benchmark contamination. Split by entity, group, user, session, or time—never naively by row when structure correlates across samples. Fit all preprocessing, normalization, tokenizers, vocabularies, and thresholds on training data only. Respect causality whenever inputs are temporal or sequential.
- **Experimental fairness.** Compare methods under matched compute, data, and hyperparameter-tuning budgets (or explicitly plot the compute/quality Pareto frontier). Report multi-seed variance or uncertainty intervals rather than cherry-picking a single favourable seed.
- **Engineering & measurement correctness.** Unit, property, and differential tests for new logic; checks of numerical and algorithmic invariants; comparison against a known analytical or reference answer where one exists. For systems and performance benchmarks, enforce measurement hygiene: warmups, isolated noise (thermal throttling, background I/O, GC pauses), pinned resources, and full latency/throughput distributions rather than single-run timings.
- **A locked holdout.** A reserved evaluation split, unseen benchmark, or untouched test workload that exploration never iterates against. That is what makes it safe to explore freely everywhere else.

**Lenient during exploration:**
- Modest or localized effect sizes. A small gain at small scale, or a sharp improvement restricted to one hard regime, can compound dramatically with scale or better engineering.
- Strict significance gates during early exploration. Report confidence intervals, standard errors, or seed spreads and let them guide attention rather than act as premature kill switches.
- Unpolished early implementations. Prototype latency, memory overhead, or rough code can be engineered later once the mechanism is understood.
- Whether an early lead is already "big enough to ship". Productionisation and operational trade-offs belong to a later stage and are never a reason to abort an informative inquiry.

---

## 4. Effects are conditional: slice by default

Real-world datasets, ML models, and software workloads are rarely uniform. A genuine capability gain or performance bottleneck can live in 10% of inputs and vanish completely in the global average. Averages hide both breakthroughs and catastrophic regressions.

Slice by default along the dimensions the thesis cares about. Common ones:
- **Data & domain regimes:** out-of-distribution shifts, rare classes, noise levels, domain subgroups, temporal periods.
- **Input & task structure:** sequence or context length, problem difficulty, sparsity, graph/tree depth, edge cases.
- **Scaling axes:** model size, dataset size, training compute, batch size, retrieval corpus size.
- **Systems & workload profiles:** cold vs. warm cache, concurrency level, payload or batch size, memory pressure, and tail behaviour (`p50`, `p95`, `p99`, `max`—not just mean).

An effect present only in one well-defined slice is still a real effect. Report it as such, and ask *why* it appears there and nowhere else.

---

## 5. Nulls, ablations, and controls are a lens, not a gate

Comparing a method or system against structured nulls, baselines, and controlled interventions reveals *where* and *why* gains actually arise. Use them to direct attention:

- **Map where real and baseline behaviour diverge.** Do this locally by slice and failure mode rather than collapsing everything into a single scalar score.
- **Use a ladder of nulls and baselines.** Each rung preserves more structure (e.g., random/shuffled labels or inputs, simple heuristics, linear/classical baselines, prior reference architecture, untuned vs. matched-budget baseline). What survives a rung is something that rung's assumptions cannot explain.
- **Ablate systematically.** Strip or swap one mechanism at a time to verify that observed gains come from the hypothesized component rather than an accidental side effect (data ordering, parameter count, regularization, compiler flag, caching).
- **Use positive controls.** Plant a known synthetic signal, construct a solvable toy regime, or run a small-subset overfit check to prove the pipeline can recover ground truth. This separates "the phenomenon is absent" from "our instrument or implementation cannot see it".
- **Calibrate the test harness itself.** Run negative controls (null-vs-null or A/A placebos, identical commits under the benchmark harness). If a placebo shows a meaningful effect, the evaluation harness or measurement setup is broken.

---

## 6. When something does not work

A negative or null result is an observation about *this specific experiment*. It is not a verdict on the underlying idea.

Before concluding that an avenue is empty:
1. **Debug.** Can the model overfit a tiny subset? Can the pipeline recover a planted synthetic signal? Does it match an oracle, analytical limit, or reference implementation where one exists? Does a profiler confirm the bottleneck is where you think it is?
2. **Slice.** Was the effect diluted by averaging across irrelevant regimes, scales, input lengths, or workloads?
3. **Vary.** Try at least one substantive alternative in representation, inductive bias, hyperparameter scale, or system formulation.
4. **State what the experiment could have detected.** Write "not detected at this scale/sensitivity", never "no signal" or "impossible".

Then **park it, do not kill it.** Record it with an explicit trigger to revisit: what new capability, scale, data, or result elsewhere would make it worth another look.

---

## 7. How to report

Each experiment records its results in its own experiment file: append-only entries in its Agent Execution Log as runs land, and an Outcome at completion ([`experiment_protocol.md`](experiment_protocol.md) section 3). Write a narrative, not a verdict:

- **What we looked at.** The question, data/workload, settings, compute budget, and slices.
- **What we saw.** Effect sizes with intervals or multi-seed variance, profiles/plots, and anything surprising or anomalous.
- **Artifact & validity checks.** What was done to rule out leakage, bugs, and measurement noise, plus anything still unverified.
- **What it suggests.** Competing explanations, including the non-obvious ones.
- **Next looks.** The cheapest follow-ups that would distinguish between those explanations.

Agents flag concerns and propose directions. **The human decides when a direction is closed.**

Keep a running log of everything tried, including dead ends: the campaign's `ledger.md` and experiment files are that log. Free exploration stays scientifically honest because the append-only record and the locked holdout keep later confirmation rigorous.

---

## 8. Stages

Exploration and confirmation require different bars. State which stage a result belongs to, and judge it only by that stage's bar.

| Stage | Question | Bar |
|---|---|---|
| Explore | Is there structure, a mechanism, or a bottleneck worth investigating? | Anything interesting that is not an artifact |
| Benchmark | Does the approach beat fair, sensible baselines anywhere? | A calibrated improvement in any meaningful slice under matched budget |
| Attribute | Which component or structure actually causes the gain? | Survives systematic ablations and exceeds matched nulls/controls |
| Confirm | Does it hold up on the locked holdout or unseen test suite? | Metrics and slices chosen beforehand; holdout evaluated once |
| Integrate | Does it hold up under real-world operational constraints? | Latency, memory, throughput, reliability, cost, maintainability, and OOD robustness |

Most work lives in the first three stages. Never apply a later stage's objection to an earlier stage's question.

---

## 9. Organising the work

Each line of research is run as a campaign under `docs/experiments/<campaign>/`, governed by [`experiment_protocol.md`](experiment_protocol.md): a `campaign.md` stating the theses and categories, one file per experiment in `backlog/`, `active/`, or `completed/`, and an append-only `ledger.md`. The campaign files are the primary record: plans, status reports, and summaries are read from them, not reconstructed from memory or chat.

The principles behind the protocol:
- **Everything goes in.** Every experiment, analysis, or idea—including long-shot leads and follow-ups suggested by a result—becomes a backlog file with its objective, context, and rough compute cost. Cost is compute runtime (GPU or CPU hours), not coding time.
- **The human steers.** Agents propose and approve P1 to P3 work to keep compute lanes loaded ([`experiment_protocol.md`](experiment_protocol.md) section 5). Only the human pins (P0), iceboxes others' work, unlocks the holdout, or closes a direction.
- **Nothing is deleted.** Finished work moves to `completed/`; iceboxed work retains its rationale and revisit trigger; the ledger and Execution Logs are strictly append-only.
- **Git is the long-term memory.** Every campaign update is committed with an explicit actor prefix: `campaign(human): …` for human decisions, `campaign(agent): …` for agent proposals, results, and upkeep (`git log --grep "campaign(human)"` lists every human decision). Code that produces queued results is committed before execution so every experimental outcome traces back to an exact commit.
