# Repository guidance

These instructions apply to every coding agent working anywhere in this
repository.

## Learning setup

This repository is a learning sandbox, not production code. Optimize for clear
examples and a short local feedback loop. Keep infrastructure and application
design only as complex as the demonstrated concept requires; add production
hardening only when the user explicitly requests it.

## Layout

The repository holds two independent setups that run the same weather
pipeline: `kind-airflow/` (plain Airflow on kind) and `kind-astro-airflow/`
(Astro Private Cloud on kind). Each folder has its own README and its own
build and teardown path. Shared agent and editor configuration stays in the
repository root. Treat each folder as one current-state architecture.

## Quick lifecycle

Every finished change must preserve a straightforward build, run, and destroy
path from a clean checkout. Keep the commands in the relevant README accurate,
compact, and safe to copy. Verify the build and teardown path in proportion to
the change.

## First-run coherence

Present one current-state architecture as though the repository had always
been built that way. Code, configuration, and documentation must agree on that
single path. Remove superseded implementations, migration and cutover
scaffolding, backward-compatibility layers, historical setup narrative,
temporary names, comparison-only artifacts, and stale references before
completion. Do not introduce a migration framework for this learning setup.

Before completing a structural change, search the entire project and confirm
that only the current architecture remains and that a learner can build and
destroy it by following the README.
