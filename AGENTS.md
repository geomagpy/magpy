# Python & Test Rules
- Always run tests using the project's virtualenv/conda environment (never system Python).
- Do not touch live databases, or archive directories during test runs except on host theia.
- Keep public function signatures and DB schemas backward compatible unless explicitly requested.
- After editing code, run targeted unittest discovery first, then the relevant package suite.