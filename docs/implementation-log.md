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
### Tasks 5–9 — observed execution and rulings

- Task 5: 52 unit tests and 5 integration tests passed (one opt-in partial-seed test skipped); fixture snapshots compared in full. Snapshot paths follow the spec's `raw/`, not a new contract.
- Task 6: grouped ratings before LEFT JOIN, report CSV read back and independently recomputed in standard Python from snapshots before success. The external verifier additionally compares every CSV–DB–Parquet value, stronger than the fixed-sample minimum. Ruling: use full driver-side comparison for this small dataset — simpler complete evidence — cost if wrong: not suitable for large-scale datasets; explicitly documented.
- Task 7: fresh namespace `bda501-test-1797835919859633527` created empty volumes and seeded fixture before testing. Observed 55 unit, 5 integration, 4 E2E passes, 1 opt-in skip; separate deliberate partial-seed test passed. Each database was actually stopped, CLI failed with exit 2 and no success metrics, then the DB was restarted. The successful run was unchanged; log secret scan passed. Ruling: `run` uses `--no-deps`, requiring explicit `up` — enables real outage failure instead of Compose silently restarting stopped DBs — cost: one explicit startup command.
- Task 8: MovieLens-01 failed independently checking quoted title 7789; movieLens-03 failed checking trailing whitespace on title 27008. Both failed runs kept their directories and had no success metrics. Added a regression test, watched it fail separately on quote escaping and whitespace trimming, then set RFC-compatible quote escaping and disabled whitespace trimming for CSV output. Post-fix suite: 56 unit, 5 integration, 4 E2E passed; 1 opt-in skip. Runs movielens-05/06 both verified in full (9,742 movies, 100,836 ratings, 610 users, 18 unrated); logical reports match within absolute 1e-9. Accepted run is movielens-05, runtime code commit ac8a67c.
- Task 9 first clean clone reproduced a packaging defect: tracked `data/manifests/source.json` made download refuse to overwrite provenance even though raw data was absent. Ruling: keep generated live manifests ignored and retain original provenance in `docs/evidence/<run>/source.json` — fresh clone can download safely without weakening overwrite protection — cost: a clone has no live source manifest until download. Failed repro namespace retained its volumes and was stopped; next attempt uses a new namespace.

### Final review fix pass

- Independent reviewer found no Critical, three Important and one Minor. Reproduced all three Important using seven regression cases: observed 7 failures before changing production code, then 7 passes. Fixed Mongo pre-cast ID validation, terminal success-marker ordering/rollback and CSV empty-record prevalidation/shared parser.
- First full suite exposed shared Spark gateway starting without JAR classpath before regression module. Set the test gateway classpath in conftest before any Spark session; did not skip tests. Verified full suite: 63 unit, 5 integration, 4 E2E passed, 1 opt-in skipped.
- Final: minor (deferred): readiness metadata cardinality/grammar hardening. Current seeder produces the proper record; pipeline count checks and independent verifier still run. Manual matching corruption of both markers is not treated as authenticated provenance. See docs/review/final-review.md.
- Ruling: Mongo source IDs must have BSON int/long type, not double/string IDs even if display looks integral — matches seeded schema and rejects fractional conversion before cast — cost if wrong: a separate source storing whole-valued doubles needs an explicit normalization contract, not silent conversion.
- Final review declined-to-judge rulings and costs are recorded exhaustively in docs/review/final-review.md. Runtime logic changed, so original movielens-05/06 evidence is historical; final accepted runs and documents will be regenerated from the fixed commit before completion.

### Final acceptance and handoff

- Final runtime logic commit 2297131. Fresh fixture acceptance created bda501-test-1797839387576567316, seeded empty volumes, observed 63 unit + 5 integration + 4 E2E passes, 1 opt-in skip; both real DB outage tests passed and secret scan passed. Separate bda501-partial-final run: 1 passed; namespace stopped without volume deletion.
- Accepted movielens-final-01 and repeat movielens-final-02 both verified all 9,742 movies and 100,836 rating values CSV–DB–Parquet/report; 610 users and 18 unrated movies retained. Logical reports match within 1e-9. Older 05/06 evidence is historical, not the accepted run after review fixes.
- Rehearsed demo-final-01 in bda501-demo, verified and stopped. Fresh clone from 5ab5e14 in bda501-repro-final downloaded again, used fresh secrets/volumes/outputs and matched final accepted values; cache reused explicitly, host output write/delete passed.
- Regenerated DOCX→PDF (9 pages), PPTX→PDF (10 slides, all notes present); read back run IDs/counts, checked DOCX health and all final rasterized pages/slides. No blocking layout defect found. Metadata-hardening Minor remains explicitly deferred in review, report and rulings.
- Final decisions and costs: docs/rulings.md. Branch kept local; no remote/merge/push. Administrative names/student IDs/rubric and testing on another member's machine remain handoff work, not claimed as verified.

