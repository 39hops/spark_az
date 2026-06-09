# Verification Checklist

Run before any "done / works / fixed / passes" claim (`AGENTS.md` §1). Paste the
real output.

## Every change
- [ ] `python -m py_compile <changed .py>` — compiles.
- [ ] `git status` shows only intended files.
- [ ] No conflict markers; no stray artifacts (`.DS_Store`, `__pycache__`).

## Notebook / tool changes (jupytext-paired)
- [ ] `bash scripts/build_notebooks.sh` run **twice** — the second run reports
      every notebook `Unchanged`. This byte-identical guarantee is what keeps
      `main` hand-typeable without spurious cell-id churn.
- [ ] Both the `.py` and the generated `.ipynb` are committed.

## Logic that can't run here (Synapse / Spark / abfss / openpyxl on the pool)
- [ ] Prove the pure logic locally against a **fake** (`mssparkutils`, `openpyxl`,
      an in-memory fs/zip): exec the library portion of the tool and assert
      behavior. Keep the proof throwaway unless it earns a place in `tests/`.
- [ ] State plainly what is **Synapse-unverified**, in both the handoff and the
      PR body. Never claim a Synapse path "works" from this env.

## Docs changes
- [ ] `grep` for links to any moved/renamed file; update each; no dead links.
- [ ] Internal anchors resolve (GitHub slug rules: lowercase, spaces→`-`, emoji
      and punctuation stripped).

## Honesty gate (`AGENTS.md` §1 — non-negotiable)
- [ ] Every "works / passes / faster" is backed by pasted real output, or
      labeled estimate / not-run / unverified.
- [ ] Implemented vs planned is not blurred — in code, commits, docs, or chat.
