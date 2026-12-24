# Copyright (c) Meta Platforms, Inc. and its affiliates.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import argparse
import shutil
import tempfile
from contextlib import closing
from decimal import Decimal
from pathlib import Path

from pyspark.sql import SparkSession


WAREHOUSE = "iceberg-fixtures"
DELETE_TABLES = {"position_deletes_v2": 2, "deletion_vectors_v3": 3}


def write_identity_partitions(gateway, tables):
    # Use Iceberg's API on the Spark JVM so the schema retains UUID and fixed types.
    jvm = gateway.jvm
    iceberg = jvm.org.apache.iceberg
    types = iceberg.types.Types
    optional = types.NestedField.optional
    schema = iceberg.Schema(
        [
            optional(1, "price", types.DecimalType.of(10, 2)),
            optional(2, "created_at", types.TimestampType.withZone()),
            optional(3, "key", types.UUIDType.get()),
            optional(4, "code", types.FixedType.ofLength(3)),
        ]
    )
    spec = iceberg.PartitionSpec.builderFor(schema)
    for name in ("price", "created_at", "key", "code"):
        spec.identity(name)
    table = (
        tables.buildTable(f"viewfs://{WAREHOUSE}/identity_partitions_v1", schema)
        .withPartitionSpec(spec.build())
        .withProperties({"format-version": "1"})
        .create()
    )
    price = Decimal("-123.45")
    uuid = jvm.java.util.UUID.fromString("00112233-4455-6677-8899-aabbccddeeff")
    partition = iceberg.PartitionData(table.spec().partitionType())
    partition.set(0, price)
    partition.set(1, 1700000000123456)
    partition.set(2, uuid)
    # The fixture has a null fixed-width partition value.
    row = iceberg.data.GenericRecord.create(table.schema())
    row.setField("price", price)
    row.setField(
        "created_at",
        jvm.java.time.Instant.ofEpochSecond(1700000000, 123456000).atOffset(
            jvm.java.time.ZoneOffset.UTC
        ),
    )
    row.setField("key", uuid)
    factory = iceberg.data.GenericAppenderFactory(table.schema(), table.spec())
    output = table.io().newOutputFile(f"{table.location()}/data/data.parquet")
    with closing(
        factory.newDataWriter(
            iceberg.encryption.EncryptedFiles.plainAsEncryptedOutput(output),
            iceberg.FileFormat.PARQUET,
            partition,
        )
    ) as writer:
        for _ in range(12):
            writer.write(row)
    table.newFastAppend().appendFile(writer.toDataFile()).commit()


def write_equality_deletes(spark, gateway, tables):
    spark.sql("""
      CREATE TABLE fixture.equality_deletes_v2 (account_id INT NOT NULL, quantity INT, region STRING NOT NULL)
      USING iceberg TBLPROPERTIES ('format-version' = '2', 'write.distribution-mode' = 'none')
    """)
    spark.sql("""
      INSERT INTO fixture.equality_deletes_v2 VALUES (1, 10, 'west'), (2, 20, 'west'), (3, 30, 'west')
    """)
    # Spark SQL writes position deletes. Use Iceberg's equality-delete writer in the same JVM.
    iceberg = gateway.jvm.org.apache.iceberg
    table = tables.load(f"viewfs://{WAREHOUSE}/equality_deletes_v2")
    schema = table.schema().select(["account_id", "region"])
    field_ids = gateway.new_array(gateway.jvm.int, 2)
    field_ids[0] = table.schema().findField("account_id").fieldId()
    field_ids[1] = table.schema().findField("region").fieldId()
    factory = iceberg.data.GenericAppenderFactory(
        table.schema(), table.spec(), field_ids, schema
    )

    def write_delete_file(name):
        output = table.io().newOutputFile(f"{table.location()}/data/{name}")
        with closing(
            factory.newEqDeleteWriter(
                iceberg.encryption.EncryptedFiles.plainAsEncryptedOutput(output),
                iceberg.FileFormat.PARQUET,
                None,
            )
        ) as writer:
            for account in (1, 2):
                row = iceberg.data.GenericRecord.create(schema)
                row.setField("account_id", account)
                row.setField("region", "west")
                writer.write(row)
        return writer.toDeleteFile()

    original = write_delete_file("equality-deletes-original.parquet")
    table.newRowDelta().addDeletes(original).commit()
    delete_sequence = table.currentSnapshot().sequenceNumber()
    replacement = write_delete_file("equality-deletes.parquet")
    table.newRewrite().deleteFile(original).addFile(
        replacement, delete_sequence
    ).commit()


def write_partitioned_delete_table(spark, table_name, version):
    table = f"fixture.{table_name}"
    spark.sql(f"""
      CREATE TABLE {table} (
        row_id INT, account_id INT, region STRING,
        year_ts TIMESTAMP, month_ts TIMESTAMP, day_ts TIMESTAMP, hour_ts TIMESTAMP,
        enabled BOOLEAN, token BINARY, weight DOUBLE
      ) USING iceberg
      PARTITIONED BY (
        bucket(16, account_id), truncate(3, region),
        years(year_ts), months(month_ts), days(day_ts), hours(hour_ts),
        enabled, token, weight
      )
      TBLPROPERTIES (
        'format-version' = '{version}',
        'write.delete.mode' = 'merge-on-read',
        'write.distribution-mode' = 'none'
      )
    """)
    spark.sql(f"""
      INSERT INTO {table}
      SELECT row_id, account_id, region, ts, ts, ts, ts, enabled, token, weight
      FROM VALUES
        (1, 34, 'alpine', TIMESTAMP '1969-12-31 23:59:59.999999', true, X'0102', CAST('NaN' AS DOUBLE)),
        (2, 34, 'alpine', TIMESTAMP '1969-12-31 23:59:59.999999', true, X'0102', CAST('NaN' AS DOUBLE)),
        (3, 34, 'zebra', TIMESTAMP '1970-01-02 01:00:00', false, X'03FF', -1.5D),
        (4, NULL, NULL, NULL, NULL, NULL, NULL)
      AS input(row_id, account_id, region, ts, enabled, token, weight)
    """)
    spark.sql(f"DELETE FROM {table} WHERE row_id = 1")

    manifests = spark.sql(f"SELECT content FROM {table}.manifests").collect()
    if sorted(manifest.content for manifest in manifests) != [0, 1]:
        raise ValueError(f"Expected one data and one delete manifest, got {manifests}")


def write_partition_evolution(spark):
    spark.sql("""
      CREATE TABLE fixture.partition_evolution (id BIGINT, category STRING, amount INT)
      USING iceberg PARTITIONED BY (category)
      TBLPROPERTIES ('format-version' = '2', 'write.distribution-mode' = 'none')
    """)
    spark.sql("""
      INSERT INTO fixture.partition_evolution
      SELECT id, array('alpha', 'bravo', 'charlie')[CAST(id % 3 AS INT)], CAST(id AS INT)
      FROM range(0, 6)
    """)
    spark.sql(
        "ALTER TABLE fixture.partition_evolution ADD PARTITION FIELD bucket(4, id)"
    )
    spark.sql("ALTER TABLE fixture.partition_evolution ALTER COLUMN amount TYPE BIGINT")
    spark.sql("""
      INSERT INTO fixture.partition_evolution
      SELECT id, array('alpha', 'bravo', 'charlie')[CAST(id % 3 AS INT)], id
      FROM range(6, 12)
    """)


def write_manifest_rewrite_v4(spark):
    spark.sql("""
      CREATE TABLE fixture.manifest_rewrite_v4 (id BIGINT, category STRING)
      USING iceberg PARTITIONED BY (category)
      TBLPROPERTIES ('format-version' = '4', 'write.delete.mode' = 'copy-on-write',
                     'write.distribution-mode' = 'none')
    """)
    spark.sql("""
      INSERT INTO fixture.manifest_rewrite_v4 VALUES (1, 'alpha'), (2, 'alpha'), (3, 'bravo')
    """)
    spark.sql("DELETE FROM fixture.manifest_rewrite_v4 WHERE id = 1")


def write_manifest_codecs(gateway, fixtures):
    avro = gateway.jvm.org.apache.avro
    java = gateway.jvm.java
    metadata = fixtures / "identity_partitions_v1" / "metadata"
    output = fixtures / "manifest_codecs"
    output.mkdir()
    files = (
        (
            next(metadata.glob("snap-*.avro")),
            "manifest_list_bzip2.avro",
            avro.file.CodecFactory.bzip2Codec(),
        ),
        (
            next(metadata.glob("*-m0.avro")),
            "manifest_xz.avro",
            avro.file.CodecFactory.xzCodec(6),
        ),
    )
    for source, target, codec in files:
        with (
            closing(
                avro.file.DataFileReader(
                    java.io.File(str(source)), avro.generic.GenericDatumReader()
                )
            ) as reader,
            closing(
                avro.file.DataFileWriter(
                    avro.generic.GenericDatumWriter(reader.getSchema())
                )
            ) as writer,
        ):
            writer.setCodec(codec)
            for key in reader.getMetaKeys():
                if not key.startswith("avro."):
                    writer.setMeta(key, reader.getMeta(key))
            writer.create(reader.getSchema(), java.io.File(str(output / target)))
            while reader.hasNext():
                writer.append(reader.next())


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, required=True)
    output = parser.parse_args().output
    output.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory(prefix="iceberg-spark-fixtures-") as warehouse:
        spark = (
            SparkSession.builder.appName("iceberg-manifest-fixtures")
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            )
            .config(
                "spark.sql.catalog.fixture", "org.apache.iceberg.spark.SparkCatalog"
            )
            .config("spark.sql.catalog.fixture.type", "hadoop")
            # ViewFS gives the table stable URIs backed by a temporary local directory.
            .config("spark.sql.catalog.fixture.warehouse", f"viewfs://{WAREHOUSE}/")
            .config(
                f"spark.hadoop.fs.viewfs.mounttable.{WAREHOUSE}.linkFallback",
                Path(warehouse).as_uri(),
            )
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        try:
            context = spark.sparkContext
            gateway = context._gateway
            tables = gateway.jvm.org.apache.iceberg.hadoop.HadoopTables(
                context._jsc.hadoopConfiguration()
            )
            write_identity_partitions(gateway, tables)
            write_equality_deletes(spark, gateway, tables)
            for table_name, version in DELETE_TABLES.items():
                write_partitioned_delete_table(spark, table_name, version)
            write_partition_evolution(spark)
            write_manifest_rewrite_v4(spark)
            for table_name in (
                "identity_partitions_v1",
                "equality_deletes_v2",
                *DELETE_TABLES,
                "partition_evolution",
                "manifest_rewrite_v4",
            ):
                shutil.copytree(
                    Path(warehouse) / table_name,
                    output / table_name,
                    ignore=shutil.ignore_patterns("*.crc"),
                )
            write_manifest_codecs(gateway, output)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
