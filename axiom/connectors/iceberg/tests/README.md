# Iceberg Avro metadata reader tests

The compatibility reference is Apache Iceberg Java 1.11.0. The assertions in
`IcebergAvroReaderTest.cpp` exercise the public manifest reader, manifest-list
reader, and the Avro reader factory using C++ and the Iceberg tables documented
in [fixtures/README.md](fixtures/README.md).

The following table maps the Java test suites to their reader-side coverage.
The Java sources are available under the `apache-iceberg-1.11.0` release tag in
`core/src/test/java/org/apache/iceberg` and
`api/src/test/java/org/apache/iceberg`.

| Java test suite | Reader behavior covered | C++ tests |
| --- | --- | --- |
| `TestManifestReader` | Snapshot inheritance and invalid unassigned snapshot IDs, uncommitted and committed row IDs, partition spec evolution, metadata-header fallback, entry positions and manifest paths, position-delete references, deletion vectors, invalid split offsets | `manifestEntryInheritance`, `evolvedPartitionProjection`, `readsLegacyPartitionSpecFromHeader`, `partitionEvolutionFixture`, `liveEntriesAndMetrics`, `projectedRowIdsAndOrdinalsAcrossBatches`, `deleteManifestReferences`, `partitionTransformsAndDeletes`, `splitOffsetsOutsideFile` |
| `TestManifestReaderStats` | Full and projected statistics, stats needed for filtering, excluding nonmatching files, dropping stats for file-path projections, retaining record count and selected stats | `manifestStatsProjection` |
| `TestManifestWriterVersions`, `TestManifestWriter`, `TestManifestListVersions`, `TestRowLineageAssignment`, `TestSequenceNumberForV2Table` | Reading v1 through v4 metadata, content and sequence defaults, inherited and explicit row IDs and sequence numbers, manifest rewrites, old list projections, mixed first row IDs, missing row counts and partition summaries | `readsManifestAndList`, `manifestEntryInheritance`, `legacyManifestListDefaults`, `manifestListMixedRowIds`, `v4ManifestRewrite`, `projectedRowIdsAndOrdinalsAcrossBatches`, `manifestListSummaries`, `javaEqualityDeletes` |
| `TestManifestEncryption`, `TestManifestListEncryption`, `TestEncryptingFileIO` | Key metadata and list key IDs, decryption through an encryption-aware FileIO, access with a missing key, reading lists across key rotations | `encryptedManifestAndList`, `encryptedManifestListKeyRotation`, `encryptedManifestVersions` |
| `TestManifestEntryStatus`, `TestPartitionSet`, `TestInclusiveManifestEvaluator` | Persisted status IDs, exact partition matching including null and NaN values, partition pruning with missing statistics and a single value | `liveEntriesAndMetrics`, `invalidManifestEntryStatus`, `readsManifestAndList`, `partitionFiltersSkipEmptyFiles`, `nanPartitionSetMatchesJava`, `manifestListSingleValuePruning` |
| `avro/TestAvroReadProjection`, `TestReadProjection`, `TestAvroNameMapping`, `TestNameMappingWithAvroSchema`, `TestBuildAvroProjection`, `TestAvroSchemaProjection`, `TestPruneColumns`, `TestHasIds` | Field IDs, renamed and reordered fields, omitted optional fields, projections of metadata maps, arrays and records, inferred and explicit name mapping | `projectByIdInBatches`, `missingRequiredField`, `duplicateFieldId`, `nameMappingForIdlessManifest`, `renamedMetricMapFields`, `projectWithNameMapping`, `manifestListMixedRowIds` |
| `avro/TestReadDefaultValues`, `TestAvroOptionsWithNonNullDefaults`, `TestAvroEnums`, `TestSchemaConversions`, `TestGenericAvro`, `TestInternalAvro` | Primitive and logical types used in manifest metadata, decimal promotion, optional and default values, nulls, enum strings | `decimalEncodingsAndPromotion`, `legacyLogicalTypes`, `projectByIdInBatches`, `nonNullFirstUnionDefaults`, `primitiveIdentityPartitions`, `temporalIdentityPartitions`, `fixedWidthPartition`, `voidPartition`, `readsManifestAndList`, `partitionTransformsAndDeletes` |
| `avro/TestAvroIterable`, `TestManifestWriterVersions` | Closing streams on success and failure, whole-container reads, compression codecs | `closesManifestStreamOnDestruction`, `closesManifestStreamOnOpenFailure`, `explicitCloseClosesStreamOnce`, `manifestListSummaries`, `compressedManifestEntries`, `emptyPaddedDeflateBlock`, `readsManifestAndList` |

Manifest metadata includes references to Parquet data files, equality and
position delete files, and deletion vectors. Tests of reading data records,
split ranges of Avro data files, writing table data and applying deletes belong
to the corresponding data readers and table operations.
