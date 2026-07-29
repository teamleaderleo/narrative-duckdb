# Fieldwork DuckDB boundary trial

## In simple words

This owned testbed runs synthetic DuckDB workloads for Fieldwork issue #28. It checks interruption and rollback, abrupt process exit and reopening, low-memory sorting and temporary files, Parquet loading, and multi-connection visibility. The branch carries no production data and can be deleted after the scout is accepted.

- Owner: `chatgpt:gpt-5.6-thinking`
- Fieldwork assignment: `teamleaderleo/fieldwork#28`
- Target runtime: DuckDB Python 1.5.5
- Testbed base: `c9418ffa81f85e320d1367c91ccefd9faf4e0721`
- Branch: `fieldwork/duckdb/issue-28-boundary-probe`
- Command: `python fieldwork/issue28_probe.py --output fieldwork/results/issue28-latest.json`
- Data policy: generated integers, hashes, temporary database files, and generated Parquet only
- Network policy: dependency installation only; probe execution uses no network
- Rollback: close the pull request and delete this branch
- Upstream contact authorized: `false`
