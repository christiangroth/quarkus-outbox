# Agent Instructions for quarkus-outbox

This file is the single source of truth for all coding agents (Claude Code, Codex, Copilot, Gemini/Antigravity, ...). Tool-specific files (`CLAUDE.md`)
only import or point to it. Keep everything an agent needs to know in this repository (here or under `docs/`), never only in a local agent memory.

## Agent Environment

- **JDK 25** (Temurin) is required (see `.sdkmanrc`).
- **`GHCR_PAT`** must be set: a GitHub token with `read:packages`, used by `settings.gradle.kts` to resolve the release-notes Gradle plugin from GitHub Packages
  (`maven.pkg.github.com`). Without it, Gradle fails at configuration time. In GitHub Actions it comes from the repository secret `GHCR_PAT`; in cloud agent
  environments set it as an environment variable; locally `GHCR_PAT=$(gh auth token)` works.
- The `@claude` GitHub Action (`.github/workflows/claude.yml`) and the Copilot coding agent (`.github/workflows/copilot-setup-steps.yml`) prepare exactly this
  environment.

## Build & Test Commands

```bash
# Run full build (includes tests and static analysis)
./gradlew build

# Run tests only
./gradlew test

```

## Green Build Requirement

CI (`gradle.yml`) runs automatically on every push to every branch (no `branches: [main]` filter), so pushes are validated without waiting for a PR. Still:

- **Run `./gradlew build` locally before pushing** to catch issues early.
- **Never use `[no ci]`/`[skip ci]`** in commit messages to bypass this validation.
- If CI fails, fix the underlying issue — do not skip it.
- **Exception for time-limited agent sessions:** see "Running Gradle in Time-Limited Agent Sessions" below.

## Running Gradle in Time-Limited Agent Sessions

This applies whenever a single command execution is time-limited (e.g. the Claude Code GitHub Action, whose Bash tool has a hard execution ceiling of a few minutes per call). A full `./gradlew build` (tests, static analysis) can exceed that ceiling and gets killed at an inconsistent point from run to run — do not rely on it in this context.

- **Never background a Gradle invocation** (no `run_in_background` / async execution). A build that keeps running after its tool call is considered "timed out" produces results that cannot be trusted or awaited.
- **Scope the build to what you touched** for a fast, reliable local signal, e.g. `./gradlew test` for a quick check instead of the whole-repo `build`.
- **Push the branch and open the PR**, then rely on the `gradle.yml` workflow (triggered automatically on every push) as the authoritative full-build gate. Poll with `gh pr checks` (short, non-blocking calls) to confirm it goes green rather than reproducing the whole build locally.

## Task Completion

A task is only complete once:
1. The relevant tests/checks for what you touched are green (see above), and CI on the pushed branch is green or at least running.
2. Changes are committed and pushed.
3. A pull request is open via `gh pr create` — check first with `gh pr list --head <branch>` whether one already exists for the branch; if so, use `gh pr edit` instead of opening a second one.

Never end a task with "PR still to be opened" as an open item, and never end silently after a partial change. If a step fails (e.g. `git push` or `gh pr create`), retry (e.g. with a different branch name); if it still fails, state the failure and the reason explicitly in a comment. If, after investigation, no code change turns out to be needed, say so explicitly in a comment instead of ending without any response.

## Incremental Commits

Don't wait until the very end and bundle everything into one commit: commit and push after each self-contained step. As soon as the first meaningful commit is pushed, open a draft pull request (`gh pr create --draft`) and keep updating its description as work progresses; only take it out of draft once everything is done. This way, even an interrupted run leaves a visible trace instead of ending without one.

## Formatting

All code must follow the formatting rules in `.editorconfig`. The most important rules for Kotlin:

- **2-space indentation** (not 4), no tabs
- **CRLF line endings**
- **Max line length:** 180 characters
- **Insert final newline** in every file

Always format new and edited files according to `.editorconfig` before committing.

## Documentation

- **Architecture:** [docs/arc42.md](docs/arc42.md)

## Creating GitHub Issues

- **Splitting larger work:** When a larger piece of work is broken down into multiple smaller, individually releasable issues, give all of them a shared title prefix and a counter suffix, e.g. `Import UI Redesign (1/4)`, `Import UI Redesign (2/4)`.
- **Releasable in isolation:** Every issue must be releasable on its own — it must not depend on other open issues being merged first to be safely shippable.
- **No labels:** Never add labels to issues and never create labels in the repository. Classify via a title prefix instead, e.g. `Idee: ...` for ideas that are
  not yet a task.

## Pull Requests & Merging

- Always branch from and target `main`. Never stack PRs on top of other PR branches: releases are only built from `main`, so a PR merged into another feature
  branch silently never ships.
- Merging is done by the maintainer. Only merge yourself when explicitly asked to ("merge when green"): wait for CI with `gh pr checks <n> --watch --fail-fast`,
  then `gh pr merge <n> --squash --delete-branch`. Never change repository settings (e.g. auto-merge) to get a PR merged.

## Documentation Rules

- ADRs and architecture docs are self-contained: never name or link other projects or repositories, even if an idea was inspired by one. Describe decisions as
  motivated by this project's own needs.
- Never write secrets, tokens, passwords or local machine paths into files, commits, issues or PRs.

## Release Note Snippets

**A snippet is mandatory for every branch, even for purely internal changes.** The `releasenotesGenerate` task (part of `./gradlew build`) fails on every branch except
`main` and `dependabot/*` if no snippet exists. The content rules below decide *what* to write, not *whether* to write one.

**Snippet filename:** `docs/releasenotes/snippets/{branch-last-segment}-{type}.md` where `{type}` is one of `bugfix` or `feature`.

**Snippet content:** Briefly describe what was changed or added on the branch. Each line should follow the pattern `* {branch-last-segment}: Description of the change.` Feel free to use multiple short lines, describing the change without technical detail. Only include **user-facing or dependency changes** in release notes. Do not add implementation details, refactoring notes, or internal structural changes (e.g. package renames, build task additions).

**Type selection:** Use `feature` for new user-facing functionality. Use `bugfix` for fixes and chore/internal changes (e.g. refactoring, configuration restructuring, dependency updates).
