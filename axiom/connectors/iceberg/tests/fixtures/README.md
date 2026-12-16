# Iceberg table and manifest fixtures

Each table directory contains a complete Iceberg table with table metadata, manifest
lists, manifests, and the Parquet or Puffin files they reference. Tests resolve
`viewfs://iceberg-fixtures/<table-name>/...` relative to this directory.

All tables were generated in Spark **4.1.1** with Apache Iceberg **1.11.0**.
The generator uses Spark SQL for table operations and calls the Iceberg API in
the Spark JVM to create the UUID and fixed-width schema and write equality deletes.

## Fixture contents

### `identity_partitions_v1`

This format v1 table has one Parquet file with 12 rows. The identity partition
contains a decimal price of `-123.45`, a microsecond timestamp with time zone,
a UUID, and a null three-byte fixed value. The manifest includes column metrics
and a Parquet split offset.

### `equality_deletes_v2`

Spark SQL appends three rows to this unpartitioned format v2 table. The Iceberg
equality-delete writer creates a Parquet delete file keyed by `account_id` and
`region` (field IDs 1 and 3). A subsequent rewrite replaces the delete file,
preserving data sequence number 2 and assigning file sequence number 3. Only
account 3 remains visible in the current snapshot.

### `position_deletes_v2` and `deletion_vectors_v3`

Spark inserts the same four rows into a format v2 and a format v3 table. Both
use bucket, truncate, year, month, day, and hour transforms, plus identity
partitions on boolean, binary, and double columns. The rows include pre-epoch
timestamps, nulls, and a `NaN` value.

Spark runs `DELETE WHERE row_id = 1` on both tables. The v2 table records a
Parquet position-delete file. The v3 table records a deletion vector in a Puffin
file and carries row IDs. Both current snapshots return rows 2, 3, and 4.

### `partition_evolution`

Spark creates a format v2 table and inserts IDs 0–5 under the `category`
partition spec. It adds `bucket(4, id)` to the spec, promotes `amount` from
`INT` to `BIGINT`, and inserts IDs 6–11. The current snapshot contains six rows
under each partition spec. The first snapshot still contains the original six
rows.

### `manifest_codecs`

These two files contain the manifest list and manifest from
`identity_partitions_v1`, rewritten using the Apache Avro library in the Spark
JVM with bzip2 and XZ compression, respectively. Their record schemas, metadata
and values are preserved. They exercise additional codecs for Iceberg metadata.

### `manifest_rewrite_v4`

Spark creates a format v4 table partitioned by `category`. It appends three
rows and deletes one with copy-on-write semantics. The manifest lists and
manifests cover the v4 metadata layout, including added, existing, and deleted
entries and preservation of the first row IDs when the manifest is rewritten.
The tests open the Avro metadata files directly.

## Table regeneration

Run the [generator](generate_spark_tables.py) from this directory with Spark
4.1.1 and a fresh output directory.

```sh
spark-submit --master 'local[2]' \
  --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0 \
  generate_spark_tables.py --output /path/to/fixture-output
```

Copy each generated table directory and the `manifest_codecs` directory in full.
Iceberg assigns new snapshot IDs
and file names on each run, and the metadata references those files.
