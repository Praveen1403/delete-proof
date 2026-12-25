# Erasure report

**complete**: customer `cb88e3a3c541`, 2026-12-25T09:30:36+00:00 to 2026-12-25T09:33:43+00:00.

Technical evidence, not legal advice. People are named only by a keyed hash.

- Tickets deleted: 7
- Other people's tickets redacted: 1

## After

| Verdict | Store | Location | Identifiers | Note |
|---|---|---|---|---|
| expires | postgres | `postgres/pg_wal/000000010000000000000003` |  | write-ahead log: deleted once Postgres and Debezium have moved past it. No fixed date |
| gone | postgres | `1324 other locations` |  |  |
| gone | kafka | `295 other locations` |  |  |
| gone | iceberg | `1492 other locations` |  |  |
| gone | qdrant | `174 other locations` |  |  |

## Before

| Verdict | Store | Location | Identifiers | Note |
|---|---|---|---|---|
| found | postgres | `postgres/base/16384/16385` | email, full_name, id, phone | table customers |
| found | postgres | `postgres/base/16384/16390` | id |  |
| found | postgres | `postgres/base/16384/16392` | email, full_name, id, phone | table tickets |
| found | postgres | `postgres/base/16384/2619` | id | table pg_statistic |
| found | postgres | `postgres/base/16384/2840` | email, full_name, id, phone | table long values of pg_statistic |
| expires | postgres | `postgres/pg_wal/000000010000000000000001` | email, full_name, id, phone | write-ahead log: deleted once Postgres and Debezium have moved past it. No fixed date |
| gone | postgres | `1278 other locations` |  |  |
| found | kafka | `kafka/support.public.customers-0/00000000000000000000.log` | email, full_name, id, phone |  |
| found | kafka | `kafka/support.public.tickets-0/00000000000000000000.log` | email, full_name, id, phone |  |
| gone | kafka | `271 other locations` |  |  |
| found | iceberg | `seaweedfs/lake_1.dat:/buckets/lake/01a2ac89-2574-7632-add0-536aeacb0197/data/00000-0-b45cef75-a5ec-4c2d-9b5a-116e1bdba7d0.parquet` | email, full_name, id, phone | current data |
| found | iceberg | `seaweedfs/lake_5.dat:/buckets/lake/01a2ac89-258e-7112-ab4f-69cae2e1acef/data/00000-0-05e4326a-7a68-44d1-b1db-9bba9530385b.parquet` | email, full_name, id, phone | current data |
| found | iceberg | `seaweedfs/lake_5.dat:/buckets/lake/01a2ac89-258e-7112-ab4f-69cae2e1acef/data/00000-0-5d74ab40-66e5-4803-a260-9799b822c471.parquet` | full_name, id | current data |
| gone | iceberg | `1476 other locations` |  |  |
| found | qdrant | `qdrant/collections/tickets-303913b8/0/segments/4d33fb05-868f-4296-831e-80c6b22eed66/payload_storage/page_0.dat` | email, full_name, id, phone |  |
| found | qdrant | `qdrant/collections/tickets-303913b8/0/segments/c4554f37-4753-4076-a6e2-80ce0af1aa3f/payload_storage/page_0.dat` | email, full_name, id, phone |  |
| found | qdrant | `qdrant/collections/tickets-303913b8/0/segments/f3359eb5-1cf2-46c3-a74f-937030345d2d/payload_storage/page_0.dat` | full_name, id |  |
| found | qdrant | `qdrant/collections/tickets-303913b8/0/wal/open-1` | email, full_name, id, phone |  |
| gone | qdrant | `170 other locations` |  |  |
