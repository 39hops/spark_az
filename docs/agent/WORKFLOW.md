# Agent Workflow

How agents operate in this repo. Read `AGENTS.md` (the contract) first — this is
the *how*, that is the *floor*.

## Roles

- **Operator** — the human (Artin). Sets direction, approves designs, merges.
  Hand-types code from `main` into a locked-down Synapse environment, so `main`
  must always be correct and its diffs clean.
- **Implementer** — the agent doing the work: brainstorm → spec → plan →
  implement → verify → hand off.
- **Cold reviewer** — a fresh-context agent (or a later session) that reviews a
  change adversarially against `REVIEWER.md`. Never the context that wrote the
  code.

## The loop

1. **Restate** the task in one line.
2. **Brainstorm** non-trivial work into a locked-decisions design at
   `docs/superpowers/specs/YYYY-MM-DD-<topic>-design.md`; get operator approval.
3. **Plan** → a task-by-task `docs/superpowers/plans/YYYY-MM-DD-<topic>-plan.md`.
4. **Implement** one logical change per commit, referencing the spec/plan and any
   `T#/F#/Q#/L#` ids (`COMMIT_CONVENTIONS.md`).
5. **Verify** against `VERIFICATION_CHECKLIST.md` before any "done" claim.
6. **Hand off** owed work in `handoffs/HANDOFF_<topic>_<date>.md` with a
   `Status:` marker (`ACTIVE` / `COMPLETED <date> — <sha>`).
7. **Log** anything non-obvious in `LEARNINGS.md`; perf decisions in
   `PERFORMANCE_LOG.md`.

## Phase-status ledger

`CLAUDE.md` → "Current state" is the phase ledger: intent vs delivery, each row
`COMPLETED <date> — <sha>` or `NOT STARTED`. A phase is COMPLETED only when
implemented **and** verified.

## The dev-env reality

Most deliverables are Synapse paste-in `.ipynb`/`.py` under `tools/` and
`notebooks/` that **cannot run in this dev env** (no Synapse/Spark, pinned
Python). The verification gate is built around that: compile + churn-free build
+ a local proof against fakes + an honest "Synapse-unverified" caveat. Never
claim a Synapse path "works" from here.
