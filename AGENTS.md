# Environment & Tests
- Always run Python using the `jnmagpy` conda environment (`/home/leon/anaconda3/envs/jnmagpy/bin/python`, Python 3.11), never system Python (`/usr/bin/python3`).
- Ignore `.travis.yml` — it is outdated and not the source of truth for test execution.
- Standalone test routines live in `magpy/test/` and are executed directly as scripts (not via `unittest` discovery):
  - `/home/leon/anaconda3/envs/jnmagpy/bin/python magpy/test/test_di.py`
  - `/home/leon/anaconda3/envs/jnmagpy/bin/python magpy/test/test_baseline.py`
  - `/home/leon/anaconda3/envs/jnmagpy/bin/python magpy/test/test_format_autodif.py`
  - Only run `magpy/test/test_read.py` when `/home/leon/Cloud/Daten/MagPyTestFiles/datastreams/` is available.
- Many modules include their own embedded test suite executed by running the script directly (e.g., `magpy/stream.py` and modules in `magpy/lib/` with `if __name__ == '__main__'`). After editing such a module, run its embedded test when feasible alongside relevant `magpy/test/` scripts.

# Safety & Compatibility
- Do not touch live databases or archive directories during test runs except on host `theia`.
- Keep public function signatures, `DataStream` header keys, and DB schemas backward compatible unless explicitly requested.
- Do not bump `magpy/version.py`, change `cdflib` version pins in `setup.py`, or push directly to `develop`/`master` (pushes trigger `mkdocs gh-deploy --force` in `.github/workflows/deploy.yml`).
- Never read, print, or commit real credentials/keys when working near `magpy/opt/cred.py` or `magpy/scripts/addcred.py`.

# Editing Discipline
- `magpy/stream.py` and `magpy/absolutes.py` are large — make minimal, surgical edits; avoid broad reformatting or unrelated cleanup.
- Update `CHANGES.txt` only when asked or preparing a release.
