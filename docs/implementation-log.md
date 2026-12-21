# Implementation log

## Session start — 2026-12-21

- Approved scope: MovieLens ml-latest-small; MySQL movies, MongoDB ratings; Spark batch local; Docker Compose; Word/PDF/PPTX deliverables.
- Verified host: Docker Engine 29.1.3, Compose 2.40.3, x86_64; `docker run --rm hello-world` succeeded. LibreOffice and pdftoppm available. Git identity configured locally.
- No rubric or group member names/student IDs supplied; final report will retain explicit fill-in fields for those administrative details.
- No implementation, dataset download, or image build performed before approval.

## Decisions and task evidence

Append one dated entry per task. Record commands and observed outcomes; never substitute expected values for observed results.

### Task 2 — Compose runtime and connector smoke (2026-12-21)

- Ruling: use OpenJDK 17 rather than proposed Java 11. The selected Python 3.12 Bookworm image installs JDK 17 directly; the Spark 3.5.10 runtime and both connector actions worked on this JDK. Cost if wrong: an instructor rubric explicitly requiring JDK 11 would require changing the runtime and repeating both connector smoke tests.
- Official compatibility references checked: Spark 3.5.10 docs state Java 8/11/17 and Scala 2.12/2.13 support; MongoDB Spark Connector 10.7 supports Spark 3.2–3.5 and matching Scala 2.12/2.13 artifacts; MySQL Connector/J docs were checked for server/JRE compatibility.
- Runtime observed: Python 3.12.16, Java 17.0.21.1+2-1~deb12u1, PySpark/Spark 3.5.10, Scala 2.12.18, Maven 3.8.7, MySQL 8.4.13, MongoDB 8.0.40. Image digests and connector JAR hashes in `docs/evidence/runtime/software-versions.json`.
- Verification: Docker Engine/Compose available; Compose config and shell syntax pass; Spark `range(3).count()` returns 3; attempting Spark reads before probe fails as expected; after probe creation Spark JDBC and Mongo connector each return the expected row; MySQL reader DDL and Mongo reader insert are denied; smoke rows are cleaned (both probe counts verified zero).
- Build fixed one detected issue: Spark driver could not load Connector/J from the image until `/opt/jars/*` was added to Spark driver/executor classpaths. Rebuilt image; both real connector reads pass.
- Security/compose: `.env` mode 0600 and ignored by Git; mysql/mongo services healthy in isolated `bda501-fixture` namespace; no published database host ports; job mounts outputs only, not raw CSV.

### Task 3 — Source dataset, profile and fixture (2026-12-21)

- RED→GREEN: profile tests initially failed because `movielens_ingest.profile_data` was absent; downloader tests failed because `download_dataset` was absent. Added checks for quoted Unicode titles, empty/invalid IDs, invalid ratings, duplicates, orphan keys, empty sources, max title length, ZIP entry validation, checksum manifest and refusal to overwrite. Final unit suite: 23 passed.
- Downloaded the canonical GroupLens ZIP over HTTPS using Python's default verified TLS. Observed archive SHA-256 `696d65a3dfceac7c45750ad32df2c259311949efec81f0f144fdfb91ebc9e436`; movies SHA `5a5f32dd9bb3797b8e728a1b98958789d2b13f294a69fdfbc5727f8a9611aa07`; ratings SHA `aa289ca83157595d0df6aea1be6a4ded676ddc4385472e8313a8ed9805352646`. Profile: 9,742 movies, 100,836 ratings, 610 users, 18 unrated movies, 0 orphans. Archive hash matched the project reference.
- Kept exact upstream README and its usage-license passage with `data/manifests/source.json`; manifest includes source URL, UTC timestamp and hashes, with no machine paths. `data/raw` remains ignored; neither CSV nor ZIP is staged.
- Ruling: add `download`, `profile` and `test --suite ...` to `project.sh` in Task 3 because this task's accepted commands were required by the plan but not implemented in Task 1. Cost if wrong: a slightly earlier CLI surface, with no change to project scope.
- Ruling: Compose starts the job entrypoint as container root only to register the host UID/GID, then drops privileges with `setpriv` before running Python/Spark; set Java `user.home=/tmp`. Direct numeric user mapping produced unreadable root-owned files and Spark's Unix-principal login failed when the UID had no passwd entry. Cost if wrong: adjust entrypoint for a host/container account mapping and rerun the connector smoke.
- Verified entrypoint reports uid/gid 1000/1000 with a passwd name, unit tests pass as that user, profile prints the expected counts, and both Spark JDBC and Mongo connector reads pass; probe table/collection were removed and read-role checks confirmed zero remaining probe records. Spark emitted only the expected native Hadoop library warning.

### Task 4 — Safe seeding and shared readiness (2026-12-21)

- Added `seed --dataset fixture|movielens`. Both CSVs are fully profiled before database connections; MovieLens files must match the downloaded manifest hashes. Seeding refuses occupied targets, batches MySQL/Mongo writes, enforces movie and `(user_id,movie_id)` uniqueness, reads back and compares all values, then publishes matching `ready` markers with the same source manifest ID and counts.
- Integration verification on `bda501-seed-cli`: seed command returned 3 movies/3 ratings and `ready`; the independently executed integration tests confirmed every fixture value in both databases, matching metadata and 3 passed/1 intentionally skipped. A second CLI seed exited 2 with a non-empty-source refusal and left existing data unchanged.
- Unit verification: 24 passed after adding the Spark/read-only credential-boundary regression test (it first failed because `spark-job` received seed secrets, then passed after splitting out `seed-job`). Fault-injection in isolated `bda501-partial`: ordered Mongo insert failed after a prefix; the test observed two Mongo ratings and a pending marker, zero committed MySQL movie/metadata rows, and readiness rejection (1 passed). Recovery guidance limits cleanup to that explicitly disposable Compose project in `docs/seed-recovery.md`; no automatic data cleanup was added.
- First CLI invocation against a newly created namespace used the stale pre-Task-4 local image and reported the new module absent. Rebuilt the image from the project Dockerfile, reran the same CLI command, and verified the seed output above. No credentials were printed.
- Ruling: split the one-shot `seed-job` Compose service from production `spark-job`; only `spark-job` receives read credentials, while the seed/test runner receives write credentials. Cost if wrong: two Compose service definitions must keep the shared image/runtime settings aligned; runtime credential isolation is verified by a unit test.
