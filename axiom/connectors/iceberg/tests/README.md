# Iceberg Avro manifest reader

Axiom reads Iceberg manifest and manifest-list Avro containers using the stock
Iceberg C++ 0.5.0 metadata APIs. The tests use Apache Iceberg Java 1.11.0 as a
reference and read the tables described in [fixtures/README.md](fixtures/README.md).

## Differences from Iceberg Java

- **Encryption.** The reader does not open encrypted manifests or manifest
  lists. This includes manifest key metadata, snapshot key IDs, and key rotation.
- **Table format versions and schema discovery.** Iceberg C++ 0.5.0 supports
  table metadata versions 1 through 3. The tests also decode v4 manifest lists,
  but that coverage does not extend to v4 table operations. Manifest entry reads
  require the table schema and partition spec. The reader does not reconstruct
  them from legacy Avro headers.
- **Row lineage and entry metadata.** Iceberg C++ provides basic first-row-ID
  inheritance. It does not match Java's assignment and preservation rules in
  every case, including projected reads and delete manifests. It does not
  populate file ordinals or the source manifest path on returned data files.
- **Partitions and pruning.** Stock manifest conversion cannot decode non-null
  fixed-width partition values such as UUIDs. Exact partition matching differs for NaNs and
  can miss null values in void and dropped-source partitions. Repeated row or partition expression filters
  replace the previous filter. Zero-record file filtering and single-value
  manifest pruning for `NOT EQ` and `NOT IN` also differ from Java.
- **Invalid split offsets.** Stock manifest conversion does not clear
  out-of-range data-file split offsets the way Java does.

## Avro codecs

Axiom uses stock Avro C++ and supports uncompressed, deflate, Snappy, and
Zstandard manifest blocks. Manifest lists and manifests written with bzip2 or
XZ are unsupported. Opening either returns an unknown-codec error. Stock Avro
C++ can also return a sync mismatch for deflate blocks with trailing padding.

## Tested behavior

| Area | C++ coverage |
| --- | --- |
| Manifest entries | Entry status, live entries, snapshot and sequence inheritance, statistics projection, partition evolution, and rejection of null split offsets |
| Manifest lists | Legacy defaults, partition summaries, mixed first row IDs, and standalone v4 rewrite lists |
| Delete metadata | Position and equality delete references, including deletion-vector locations and byte ranges |
| Avro projection | Field IDs, renamed and reordered fields, name mapping, missing fields, defaults, and primitive and logical type decoding |
| Container I/O | Stream lifetime, uncompressed, deflate, Snappy, and Zstandard blocks, and rejection of bzip2 and XZ |

The tests cover whole manifest files and their metadata. Reading Avro data files
or byte-range splits, writing table data, and applying deletes are outside the
scope of this reader.
