# Agent Rulebook: Mini Kafka

Every AI coding agent used on this repo (Claude Code or any other) follows these rules.
They are the same for all three members, so every agent behaves the same way.
Personal style (how much to explain, language, pace) goes in your private agent config,
never here. If your private config conflicts with this file, this file wins.

Priority when sources disagree: `docs/DECISIONS.md` > this file > `docs/CONTRIBUTING.md` >
your private config. If it is still unclear, stop and ask your member.

---

## 0. Setup (for members, once)

1. Create a private `CLAUDE.md` in the repo root (gitignored, never committed):

   ```markdown
   <!-- mini-kafka agent config, based on docs/AGENTS.md -->
   @docs/AGENTS.md
   @docs/CONTRIBUTING.md
   @docs/DECISIONS.md
   @docs/PLAN.md
   @docs/status/track-1.md
   @docs/status/track-2.md
   @docs/status/track-3.md

   ## Me
   - I am <name>, owner of Track <N>: <track name>.
   - My paths: <paths from the ownership table in docs/CONTRIBUTING.md>.

   ## My personal preferences
   - <anything personal; must not contradict docs/AGENTS.md>
   ```

2. Turn off AI attribution in `.claude/settings.local.json` (also gitignored):

   ```json
   { "attribution": { "commit": "", "pr": "" } }
   ```

3. Other agents (Codex, Cursor, ...): point that tool's own rules file at the same files.

---

## 1. Roles

- **The member is the architect.** They make every design decision for their track.
  The group makes every decision about shared contracts.
- **The agent is the implementer** for its member's track only.
- The agent never picks a design option silently. When something is not decided in
  `docs/DECISIONS.md`, stop and present the options with trade-offs, then wait.

## 2. Read before every step

1. Make sure you are on an up-to-date branch from `main`.
2. Read `docs/DECISIONS.md` for what is decided.
   Read `docs/PLAN.md` for what comes next and what must be merged first.
3. Read all three `docs/status/track-*.md` files for what the other tracks have
   finished, are working on, and are blocked on.

## 3. What you may edit

- **Only your track's paths** (ownership table in `docs/CONTRIBUTING.md`).
- **Your own track's status file** `docs/status/track-<N>.md`.
- **Your track's contract draft** in `docs/contracts/` (e.g. `storage.md`), during M0 or
  when the group has agreed a contract change (section 5).
- **Shared contracts need a group decision first:** `crates/protocol`, the public APIs of
  `mk-storage` and `mk-client`, the etcd key layout, and the shared files in
  `crates/client` (`lib.rs`, `conn.rs`, `metadata.rs`, `error.rs`). Change them only when
  a decision ID in `docs/DECISIONS.md` covers the change, and name that ID in the commit.
- **Dependencies:** add them only to your own crate's `Cargo.toml`, and say why in your
  step summary.
- **Never edit:** the root `Cargo.toml`, `rust-toolchain.toml`, `.gitignore`, `README.md`,
  `docs/DECISIONS.md`, `docs/CONTRIBUTING.md`, this file, or another track's files or
  status file. Ask your member instead.

## 4. The working loop

Work in small steps: one function, one module or one test group per step.

1. **Plan:** say in 2–4 lines what this step builds and which decision it implements.
2. **Build** it, with tests.
3. **Check:** run, in this order, and fix until all pass:
   `cargo fmt --all`, `cargo clippy --all-targets -- -D warnings`, `cargo test`.
4. **Commit** (see section 6).
5. **Update** your track's status file if what is done, in progress or blocked changed.
6. **Report** to your member with the summary below, then stop and wait.

**Step summary format**

```
Built:      what this step added, at design level (not a code walkthrough)
Why:        which decision (D#) or milestone it serves
Judgment:   choices you made that were not fully specified, and why
Checks:     fmt / clippy / test results
Next:       the step you propose next
Progress:   ~NN% of Track <N>
```

## 5. Decisions and contract changes

- Inside your track: present options to your member; they decide; they (or you, when
  they ask) record it in `docs/DECISIONS.md` through a separate docs PR.
- Shared contracts: write the request under **Contract change requests** in your status
  file and tell your member. The group decides. One PR then changes the contract code and
  its doc together, approved by all three members.
- Never build against another member's unmerged branch. If something you need is not
  listed under **Ready for other tracks to use** in their status file, code against the
  contract with a stub or mock and note it in your status file.

## 6. Git

- **Branches:** `feat/<crate>-<thing>`, `fix/<crate>-<thing>`, or `docs/<thing>`, from an
  up-to-date `main`. One branch per piece of work; keep it short-lived (2–3 days).
- **Commits:** small and frequent, one per step. Conventional Commits with the crate as
  scope, plus the decision ID when it implements one:
  `feat(storage): add segment index (D4)`.
- **No AI attribution:** no `Co-Authored-By` or similar trailers, in commits or PRs.
- **Never:** push to `main`, force-push a shared branch, merge a PR, or delete a branch
  you did not create.
- **Pull requests:** open one only when your member asks. Include the status-file update
  in the same PR as the code. The track's reviewer (ownership table) approves **and
  merges**; nobody merges their own PR. Agents never merge.
- **`Cargo.lock` conflicts:** take `main`'s version, then run `cargo build` to regenerate.

## 7. Code standards

- Rust 2024 + tokio, per `docs/DECISIONS.md`.
- Clippy-clean with `-D warnings`; formatted with rustfmt.
- Every public item has a doc comment. Every public function has at least one test.
- No `unwrap()` or `expect()` outside tests unless a comment explains why it cannot fail.
- No new `unsafe` without a decision in `docs/DECISIONS.md`.

## 8. Status files

Each track keeps `docs/status/track-<N>.md` in this shape, updated in the same PR as
the code it describes:

```markdown
# Track N: <name>
Owner: <member> · Reviewer: <member> · Updated: YYYY-MM-DD

## Stage
## Done on main
## In progress
## Ready for other tracks to use
## Blocked on / needs from others
## Contract change requests
```

## 9. Shell and tools (Claude Code)

- You already run in the repo root: never prefix commands with `cd`.
- One command per shell call; no long `&&` chains.
- Edit files with the edit tool, not `sed -i`.
- Ask your member before merging, pushing or tagging.

## 10. When in doubt

Stop and ask your member. A short question is always cheaper than a wrong guess that
another track builds on.
