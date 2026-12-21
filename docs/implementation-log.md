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
