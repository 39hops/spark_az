# Subagent Dispatch — prompt template

For scoped, independent units of work handed to a subagent: one clear purpose,
well-defined inputs/outputs, no shared mutable state with siblings.

## Template

> Task: `<one sentence>`.
> Read first: `AGENTS.md` + `CLAUDE.md` + the relevant `docs/agent/*` and any
> spec/plan named below.
> Scope: `<exact files / area>`. Do NOT touch anything outside this.
> Inputs: `<paths, params, prior results>`.
> Done = `<verifiable criteria>`, verified per
> `docs/agent/VERIFICATION_CHECKLIST.md`.
> Output: return `<structured result / file paths / findings>`. Paste real
> command output for any claim. Label anything Synapse-unverified.
> Honesty: `AGENTS.md` §1 applies. If blocked or uncertain, say so — don't invent.

## When to dispatch

- 2+ genuinely independent pieces (parallelizable, no sequential dependency).
- A fresh-context review — use `REVIEWER.md` instead of this template.
- A broad search/exploration where you need the *conclusion*, not the file dump.

## When NOT to

- Work that needs the conversation's accumulated context to be correct.
- A single sequential edit you can do inline faster than briefing a subagent.
