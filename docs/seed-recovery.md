# Recovering from an incomplete seed

Seeding validates both CSVs before connecting to either database, refuses any non-empty target, and never truncates or deletes data. It writes in batches, reads back and compares every fixture row, then stores one readiness record in each database with the same source-manifest ID and row counts. The records become `ready` only after the data checks. MySQL and MongoDB do not share a distributed transaction: a process or database failure can leave partial MongoDB rows and a `pending` marker. The normal seed command refuses to overwrite that state.

## Recovery rules

- **Real or valuable data:** do not rerun seed, truncate tables, or delete records. Preserve both database states and logs, inspect the failing source, and recover in a separately named Compose project/volume after deciding how to reconcile the data.
- **Disposable test namespace:** stop only that namespace and remove only its project-labeled volumes after verifying the project name. For example, the deliberate partial-write test uses `bda501-partial`:

```bash
./project.sh --project bda501-partial down
docker volume ls --filter label=com.docker.compose.project=bda501-partial
docker compose --project-name bda501-partial down --volumes
```

The last command is destructive to that project's MySQL and MongoDB volumes. Do not change the project name to a real/demo namespace. Starting that project again creates empty volumes and is a fresh disposable test, not recovery of the previous data.

## Fault-injection evidence

The test namespace `bda501-partial` adds a deliberately stricter MongoDB unique index on `user_id`. The fixture contains repeat ratings by a user, so ordered `insert_many` inserts a prefix and then fails. The test verifies MongoDB has a partial prefix and `pending` metadata, MySQL's transaction rolled back to zero movie/metadata rows, and `load_ready_metadata` rejects the source. This demonstrates that a single ready marker or a partial source is not an ingestable dataset. The fault-injection test is opt-in with `RUN_PARTIAL_SEED_TEST=1` and must only run against a newly created disposable Compose project.
