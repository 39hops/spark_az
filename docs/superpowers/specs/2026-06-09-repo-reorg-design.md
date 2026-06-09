# Repo reorg — notebooks+tools-first + agent-workflow backport — Design Spec

**Date:** 2026-06-09
**Status:** APPROVED-DESIGN — implemented 2026-06-09 (Q1 merge-now, Q2 cheat
sheet → docs/guides/, Q3 fuller workflow; all approved by operator)
**Author:** Artin (with Claude)
**Builds on:** the merged tool/notebook work (#8 child-logger, #9 xlsx_repair,
#10 cheat sheet, #11 clean_success) now unified on `main`.

## Prerequisite reading

- `AGENTS.md` — honesty contract (becomes the agent entry point).
- `CLAUDE.md` — operating doc (gets reframed).
- `README.md` — user-facing intro (gets reframed, catalog-first).
- The ply / recursive_llm repos — source of the agent-workflow patterns being
  backported (PHASE_STATUS ledger, reviewer/subagent templates,
  verification checklist, learnings/performance logs, commit cross-refs).

## Motivation

The repo started as "a Python library + Synapse notebook for orchestrating
child notebooks." It has since grown a **family of paste-in tools**
(`db`, `db_search`, `xlsx_repair`, `clean_success`) and a large **reference
cheat sheet** — and those are now where most day-to-day value is. The framing
should follow: this is a **toolbox of Synapse notebooks + paste-in tools +
references**, with `lgr` as the flagship orchestration notebook rather than
"the library the repo is."

Two constraints shape the reorg:

1. **Hand-typed from `main`.** The operator transcribes code from the public
   `main` into a locked-down work environment. Organization and discoverability
   directly reduce transcription friction; gratuitous file moves add it. → keep
   churn targeted.
2. **Agent-operated.** Most changes are made by an agent. A fuller, explicit
   agent workflow (roles, verification gate, reviewer/subagent templates,
   learnings log) makes those changes consistent and self-documenting —
   dogfooding the ply / recursive_llm approach the operator likes.

## Locked decisions

| Decision | Choice |
| --- | --- |
| Identity | Reframe as a **Synapse notebooks + paste-in tools + references toolbox**. `lgr` is the flagship, not the repo's whole identity. |
| Package name | **Keep `spark_az`.** Presentational reframe only — no import/build/test-breaking rename. |
| Source of truth | **Keep `src/` + `tests/`** — they remain `lgr`'s source-of-truth **and** the canonical code-style reference (typed, Google docstrings, the patterns the tools follow). |
| Structure | **Light.** Keep `src/ notebooks/ tools/ tests/ scripts/` where they are (build + imports depend on them). Group `docs/` into `docs/guides/` (references) and `docs/agent/` (workflow). |
| Agent workflow | **Fuller backport.** `AGENTS.md` as entry point + a `docs/agent/` set: WORKFLOW, VERIFICATION_CHECKLIST, REVIEWER, SUBAGENT, LEARNINGS, PERFORMANCE_LOG, COMMIT_CONVENTIONS (T#/F#/Q#/L#). Formalize the existing phase-status ledger + handoffs convention. |
| README | **Catalog-first.** Lead with a table of every notebook + tool + reference; then quickstart; then `lgr` detail; then a pointer to the agent workflow. |

## Target structure

Light moves only. `→` marks a relocation; everything else stays put.

```
README.md                         # reframed, catalog-first
AGENTS.md                         # honesty contract + agent entry point
CLAUDE.md                         # operating doc, reframed identity

notebooks/                        # FLAGSHIP orchestration
├── lgr.{py,ipynb}
└── lgr_child.{py,ipynb}

tools/                            # paste-in utilities
├── db.py
├── db_search.{py,ipynb}
├── xlsx_repair.{py,ipynb}
└── clean_success.{py,ipynb}

docs/
├── guides/                       # references (moved from docs/ root)
│   ├── SYNAPSE_SPARK_CHEATSHEET.md   (← docs/)
│   ├── CAPABILITIES.md               (← docs/)
│   ├── ARCHITECTURE.md               (← docs/)
│   └── ROADMAP.md                    (← docs/)
├── agent/                        # NEW: the agent workflow
│   ├── WORKFLOW.md               # roles + brainstorm→spec→plan→implement→verify→handoff
│   ├── VERIFICATION_CHECKLIST.md # the gate: py_compile, churn-free build, local proof, honesty
│   ├── REVIEWER.md               # cold-reviewer subagent prompt template
│   ├── SUBAGENT.md               # subagent dispatch prompt template
│   ├── LEARNINGS.md              # gotchas log (seeded with what we hit)
│   ├── PERFORMANCE_LOG.md        # perf-relevant decisions
│   └── COMMIT_CONVENTIONS.md     # T#/F#/Q#/L# cross-ref scheme
└── superpowers/                  # unchanged (specs + plans)

src/spark_az/                     # lgr source-of-truth + code-style reference
tests/                            # lib tests (verifiability)
scripts/                         # build/test/setup
synapse/                          # reference pipeline JSON
handoffs/                         # session notes (Status: markers)
```

## The agent-workflow backport (fuller)

Each doc is seeded with real content, not empty scaffolding:

- **`AGENTS.md`** — stays the honesty contract; gains a short "How agents work
  here" section linking the `docs/agent/` set and the phase-status ledger.
- **`WORKFLOW.md`** — the operating loop and roles (operator / implementer /
  cold-reviewer), mapped to this repo's existing brainstorm→spec→plan→handoff
  artifacts.
- **`VERIFICATION_CHECKLIST.md`** — codifies the gate already in use: `py_compile`,
  churn-free `build_notebooks.sh` (run twice), local proof against a fake
  `mssparkutils`/`openpyxl` where Synapse is unavailable, and the honesty rule
  (never claim "works"/"faster" unverified).
- **`REVIEWER.md` / `SUBAGENT.md`** — prompt templates for spawning a fresh-eyes
  reviewer and for dispatching scoped subagents.
- **`LEARNINGS.md`** — seeded with concrete gotchas already discovered: openpyxl
  `docProps` datetime load failure; partitioned-output `_SUCCESS` subtree rule;
  Synapse-vs-ADF trigger variables (`@trigger().outputs.body.*`); iCloud
  corrupting `.git` refs; `mssparkutils` exact signatures.
- **`PERFORMANCE_LOG.md`** — seeded with the db_search single-scan / `fastcp` /
  prunable-date-filter decisions.
- **`COMMIT_CONVENTIONS.md`** — the T#/F#/Q#/L# (Task/Finding/Question/Learning)
  cross-ref scheme and how commits reference them.

## README reframe (outline)

1. One-line identity: "Synapse notebooks + paste-in tools + references."
2. **Catalog table** — every notebook + tool + reference, one line each, linked.
3. Quickstart (import an `.ipynb`, set params, run).
4. Flagship: `lgr` orchestration (the current README body, condensed).
5. Pointer to `docs/agent/` for contributors/agents.

## Scope boundary

**In scope:** the reframe (README/CLAUDE/AGENTS), the `docs/guides/` + `docs/agent/`
grouping, the fuller agent-workflow docs, and updating all internal links to
moved files.

**Explicitly NOT in scope:**

- **No package rename** — `spark_az` stays; no touching imports/build/tests.
- **No moving `src/ notebooks/ tools/ tests/ scripts/ synapse/`** — paths the
  build, imports, and the operator's transcription depend on.
- **No removing `lgr` / the library / the tests** — they are the flagship + the
  code-style reference.
- **No behavior changes** to any notebook or tool.

## Open questions

1. **Cheat sheet location** — move under `docs/guides/` (proposed, for
   consistency) or keep at `docs/` root for prominence?
2. **Merged branch cleanup** — delete the four merged origin branches
   (`feat/lgr-child-logger`, `feat/xlsx-repair`, `docs/synapse-cheatsheet`,
   `feat/clean-success`) as part of this pass?
3. **Dangling `fix/pipeline-json-format`** (one unmerged commit, no PR) — fold
   into this work, open its own PR, or leave?

## Verification plan

- `bash scripts/build_notebooks.sh` run twice → all notebooks `Unchanged`.
- `python -m py_compile` on every tool.
- `grep` for references to moved doc paths; update each; confirm no dead links.
- `git status` shows only intended changes; reorg lands as one PR off `main`.
