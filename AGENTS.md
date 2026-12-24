# Repository Maintenance Guidelines

1. **Keep the Flowchart in Sync (`README.md`)**: Whenever any code or workflow change alters triggers, scheduling, GitHub Actions steps (`.github/workflows/`), slot locking, state persistence, data collection, deduplication, AI analysis stages, Bark delivery, or failure/retry paths (`gha_runner.py`, `app/markets.py`, etc.), update the Mermaid flowchart in `README.md` in the same change so the diagram always matches live behavior.
2. **Preserve `app/` Manifest Integrity**: Keep `app/` synchronized with `app-sha256.json` (`python -B gha_runner.py check-manifest`) and run `python -B test_gha_runner.py` before pushing.
3. **Never Commit Secrets or Runtime State**: Never commit API keys, Bark device URLs, tokens, `.env*`, `*.cache`, `*.db`, or `state.json` to `main`.
