# Instructions for Claude Code on Meridian

Read SPEC.md before any work. It is the source of truth for what we are building.

## Who I am
I am a final-year CS student building this project to learn and to explain it in interviews. I know Python and SQL well, and I am new to streaming systems, Docker and React. Teach as you build.

## How to work
- Work on one small step at a time. Before writing code, show me a short plan and wait for my OK.
- Keep each change small enough to review. One feature per commit, with a clear commit message.
- Every feature comes with tests (pytest). Run the tests and show me the result before saying a step is done.
- Prefer simple, readable code over clever code. No unused abstractions.
- Do not add libraries, services or files that the current step does not need.
- Never invent benchmark numbers or results. Only report what you actually ran, with the command used.

## Explaining
- After each step, explain in plain language: what you built, why this design, what alternatives exist, and what an interviewer might ask about it.
- Then add a short entry to docs/decisions.md: the decision, the reason, and the trade-off.

## Project rules
- Everything runs locally with `docker compose up`.
- Configuration comes from environment variables, with a .env.example file. Never commit secrets or API keys.
- The canonical event schema changes only through a versioned migration.
- Raw events are never deleted or dropped. Unknown formats go to quarantine.
- Writes must be idempotent: processing the same event twice must store it once.

## Machine
MacBook Pro M3 Pro (Apple Silicon). Use Docker images that support arm64.
