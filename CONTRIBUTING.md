# Contributing

Thanks for your interest in Zero Lost Events. This repository is the
umbrella demo: the four Kafka components live in their own repositories
(linked from the README), while this repo holds the Compose stack, the
load generator, the AI operations module, the demo script, and the docs.

## Ground rules

- **Synthetic data only.** Never commit real accounts, real events, or
  data from any real system. If a test or example needs data, generate it.
- **No invented numbers.** READMEs, docs, and demo output must not claim
  timings, throughput, or benchmark results that were not actually
  measured in a run you can point to.
- **Plain descriptive names.** Code, files, and variables use full
  descriptive English words a new reader understands without a glossary —
  in the Python code as much as anywhere else.
- **The verdict is computed, never hard-coded.** Anything that weakens
  that property (in the demo script or the verdict tool) is a bug.

## Development

Python parts use only the standard library (plus `kafka-python-ng` for
publishing in the load generator):

```bash
python3 -m unittest discover   # run the test suite from the repo root
```

The Compose file can be syntax-checked without starting anything:

```bash
docker compose config          # validates and renders the full stack
```

## Pull requests

- Keep commits small and logical, one change per commit.
- Add or update tests for behaviour changes; the full suite must pass.
- Update `CHANGELOG.md` under an "Unreleased" heading for user-visible
  changes.
- If you change the demo flow, update `DEMO.md` in the same pull request.

## Reporting issues

Use the issue templates. For demo failures, include your OS, Docker
version, the demo step that failed, and the artifacts from `demo-data/`
(manifest summary, reconciliation output) with any local paths removed.
