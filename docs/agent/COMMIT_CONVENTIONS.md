# Commit Conventions

Conventional-commit style, plus lightweight cross-refs so commits, findings,
questions, and learnings link up.

## Message shape

```
<type>(<scope>): <imperative summary>

<why, not what — the diff shows the what. Reference the spec/plan filename the
change executes, and any cross-ref ids below.>

Co-Authored-By: Claude Opus 4.8 <noreply@anthropic.com>
```

Types: `feat`, `fix`, `perf`, `refactor`, `docs`, `chore`, `test`.
Scopes seen here: `tools`, `child`, `lgr`, `synapse`, `db_search`, `spec`,
`agent`.

## Cross-ref ids

Lightweight and optional — use them when they add real traceability:

- **T#** — Task: a unit in a `docs/superpowers/plans/` plan.
- **F#** — Finding: a reviewer/QA finding (`REVIEWER.md`).
- **Q#** — Question: an open decision recorded in a spec's "Open questions".
- **L#** — Learning: an entry in `LEARNINGS.md`.

Reference them in the body, e.g. *"Resolves T3, T4; addresses F2; applies L2."*
Ids are stable once assigned — an `L`-number never changes.

## Rules (from `AGENTS.md`)

- One logical change per commit.
- Explain the *why*.
- Reference the spec/plan filename when one exists.
- Never bypass hooks/checks without explicit operator authorization (`AGENTS.md`
  §1, §6).
