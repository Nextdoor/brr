package com.brr.producer

import io.delta.kernel.{Scan, Table}
import io.delta.kernel.data.{ColumnarBatch, ColumnVector, FilteredColumnarBatch, Row => KernelRow}
import io.delta.kernel.defaults.engine.DefaultEngine
import io.delta.kernel.engine.Engine
import io.delta.kernel.expressions.{And, Column, Literal, Predicate}
import io.delta.kernel.internal.InternalScanFileUtils
import io.delta.kernel.internal.data.ScanStateRow
import io.delta.kernel.types._
import io.delta.kernel.utils.{CloseableIterator, FileStatus}
import org.apache.hadoop.conf.Configuration
import org.apache.spark.TaskContext
import org.apache.spark.sql.SparkSession
import org.apache.spark.util.SerializableConfiguration
import org.json4s.DefaultFormats
import org.json4s.jackson.JsonMethods.parse
import org.slf4j.LoggerFactory

import java.util.Optional
import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.util.control.NonFatal

private[producer] case class PlannedSortedSlices(
    input: InputSlices,
    source: SortedSliceSource,
    slices: Seq[PlannedInputSlice],
    snapshotId: String,
    estimatedInputBytes: Long,
    plannedSliceFiles: Int
) extends Serializable

private[producer] trait SortedSliceSource extends Serializable {
  def sourceDescription: String

  def openSession(hadoopConf: Configuration): SortedSliceSession =
    new SortedSliceSession {
      override def open(
          slice: PlannedInputSlice,
          slotGroupId: Int
      ): CloseableSortedSliceIterator =
        SortedSliceSource.this.open(slice, slotGroupId, hadoopConf)

      override def close(): Unit = {}
    }

  def open(
      slice: PlannedInputSlice,
      slotGroupId: Int,
      hadoopConf: Configuration
  ): CloseableSortedSliceIterator
}

private[producer] trait SortedSliceSession extends AutoCloseable {
  def open(
      slice: PlannedInputSlice,
      slotGroupId: Int
  ): CloseableSortedSliceIterator
}

private[producer] trait CloseableSortedSliceIterator
    extends Iterator[SortedSliceRow]
    with AutoCloseable

private[producer] object CloseableSortedSliceIterator {
  val empty: CloseableSortedSliceIterator =
    new CloseableSortedSliceIterator {
      override def hasNext: Boolean = false

      override def next(): SortedSliceRow =
        throw new NoSuchElementException("No sorted-slice rows remain")

      override def close(): Unit = {}
    }
}

private[producer] object SortedSliceExport {
  private val logger = LoggerFactory.getLogger(SortedSliceExport.getClass)

  private[producer] def closeQuietly(closeable: AutoCloseable, context: String): Unit = {
    try {
      closeable.close()
    } catch {
      case NonFatal(e) =>
        logger.warn(s"Failed to close sorted-slice resource: $context", e)
    }
  }

  def parseInputSlices(rawJson: String): InputSlices = {
    implicit val formats: DefaultFormats.type = DefaultFormats

    val input =
      try {
        parse(rawJson).extract[InputSlices]
      } catch {
        case NonFatal(e) =>
          throw new IllegalArgumentException(
            s"Option 'inputSlices' must be valid JSON with sourceType, sourceTable, and slices fields: ${e.getMessage}",
            e
          )
      }

    canonicalizeAndValidateInputSlices(input)
  }

  def plan(
      spark: SparkSession,
      input: InputSlices,
      config: WriterConfig
  ): PlannedSortedSlices = {
    input.sourceType.trim.toLowerCase(java.util.Locale.ROOT).replace("_", "") match {
      case "deltatable" =>
        DeltaKernelSortedSliceSource.plan(spark, input, config)
      case other =>
        throw new IllegalArgumentException(
          s"Unsupported inputSlices.sourceType '${input.sourceType}' (canonical '$other'). " +
            "Supported sourceType values: deltaTable."
        )
    }
  }

  def write(
      spark: SparkSession,
      planned: PlannedSortedSlices,
      config: WriterConfig,
      manifestCopyPath: Option[String]
  ): WriteResult = {
    logger.info(
      s"BRR sorted-slice export start: writer=brr.from_sorted_slices " +
        s"source=${planned.source.sourceDescription} snapshot=${planned.snapshotId} " +
        s"keyspace=${config.keyspace} version=${config.version} numSlotGroups=${config.numSlotGroups} " +
        s"sliceCount=${planned.slices.size} plannedSliceFiles=${planned.plannedSliceFiles} " +
        s"plannedInputBytes=${planned.estimatedInputBytes}"
    )

    val serializableHadoopConf = new SerializableConfiguration(spark.sparkContext.hadoopConfiguration)
    val fileInfosAccumulator =
      spark.sparkContext.collectionAccumulator[String]("brr-sorted-slice-file-infos")
    val source = planned.source
    val slices = planned.slices
    val sourceDescription = planned.source.sourceDescription
    val snapshotId = planned.snapshotId

    spark
      .range(0L, config.numSlotGroups.toLong, 1L, config.numSlotGroups)
      .foreachPartition { rows: Iterator[java.lang.Long] =>
        val hadoopConf = serializableHadoopConf.value
        val partitionId = Option(TaskContext.get()).map(_.partitionId()).getOrElse(-1)
        // Acquire the session first, then the compressor, each inside the
        // other's try so any failure below a resource's creation releases it
        // (the native ZstdCompressCtx must not outlive the task).
        val session = source.openSession(hadoopConf)
        try {
          // One compressor per partition (task), shared across the slot groups
          // it exports; null when value compression is off.
          val valueCompressor = ValueCompressor.create(config)
          try {
            rows.foreach { slotGroup =>
              val slotGroupId = slotGroup.intValue()
              val opened = mutable.ArrayBuffer.empty[(PlannedInputSlice, CloseableSortedSliceIterator)]
              try {
                val streams = slices.map { slice =>
                  val iterator = session.open(slice, slotGroupId)
                  opened += slice -> iterator
                  SortedSliceStream(slice, iterator)
                }
                val merged = SortedSliceMerge.merge(
                  streams,
                  sourceTable = sourceDescription,
                  snapshotVersion = snapshotId,
                  slotGroupId = slotGroupId,
                  keyspace = Some(config.keyspace),
                  numSlotGroups = config.numSlotGroups
                )
                SstPartitionWriter
                  .writeKv(merged, slotGroupId, config, hadoopConf, partitionId, valueCompressor)
                  .foreach { fileInfo =>
                    fileInfosAccumulator.add(FileInfo.toAccumulatorValue(fileInfo))
                  }
              } finally {
                opened.foreach { case (slice, iterator) =>
                  closeQuietly(
                    iterator,
                    s"source=$sourceDescription snapshot=$snapshotId ${slice.diagnosticLabel} " +
                      s"slotGroupId=$slotGroupId partitionId=$partitionId"
                  )
                }
              }
            }
          } finally {
            if (valueCompressor != null) valueCompressor.finish(logger, partitionId)
          }
        } finally {
          closeQuietly(
            session,
            s"source=$sourceDescription snapshot=$snapshotId partitionId=$partitionId"
          )
        }
      }

    val fileInfos = fileInfosAccumulator.value.asScala.iterator
      .map(FileInfo.fromAccumulatorValue)
      .toSeq
      .groupBy(file => (file.slotGroupId, file.path, file.checksum, file.sizeBytes))
      .keys
      .toSeq
      .map { case (slotGroupId, path, checksum, sizeBytes) =>
        FileInfo(slotGroupId = slotGroupId, path = path, checksum = checksum, sizeBytes = sizeBytes)
      }

    BrrWriteResultBuilder.buildAndWrite(
      spark = spark,
      config = config,
      fileInfos = fileInfos,
      estimatedInputBytes = planned.estimatedInputBytes,
      targetRangePartitionBytes = 0L,
      rangePartitions = config.numSlotGroups,
      bySizePartitions = config.numSlotGroups.toLong,
      fanoutPerSlotGroup = 1L,
      manifestCopyPath = manifestCopyPath
    )
  }

  private[producer] def canonicalizeAndValidateInputSlices(input: InputSlices): InputSlices = {
    require(
      input.sourceType != null && input.sourceType.trim.nonEmpty,
      "inputSlices.sourceType must not be empty."
    )
    require(
      input.sourceTable != null && input.sourceTable.trim.nonEmpty,
      "inputSlices.sourceTable must not be empty."
    )
    require(input.slices != null && input.slices.nonEmpty, "inputSlices.slices must not be empty.")

    val canonicalSlices = input.slices.zipWithIndex.map { case (slice, index) =>
      require(slice != null, s"inputSlices.slices[$index] must not be null.")
      require(slice.partitionValues != null, s"inputSlices.slices[$index].partitionValues is required.")
      require(
        slice.partitionValues.nonEmpty,
        s"inputSlices.slices[$index].partitionValues must not be empty."
      )
      val canonicalPartitionValues = slice.partitionValues.map { case (key, value) =>
        require(
          key != null && key.trim.nonEmpty,
          s"inputSlices.slices[$index].partitionValues contains an empty partition column name."
        )
        require(
          value != null,
          s"inputSlices.slices[$index].partitionValues[$key] must not be null."
        )
        key.trim -> value.trim
      }
      require(
        canonicalPartitionValues.size == slice.partitionValues.size,
        s"inputSlices.slices[$index].partitionValues contains duplicate column names after trimming."
      )
      InputSlice(canonicalPartitionValues)
    }

    InputSlices(
      sourceType = input.sourceType.trim,
      sourceTable = input.sourceTable.trim,
      slices = canonicalSlices
    )
  }
}

private[producer] case class DeltaKernelSortedSliceSource(
    tableIdentifier: String,
    tablePath: String,
    snapshotVersion: Long,
    filterTypes: Map[String, String]
) extends SortedSliceSource {

  override def sourceDescription: String =
    s"deltaTable:$tableIdentifier@$snapshotVersion"

  override def openSession(hadoopConf: Configuration): SortedSliceSession = {
    val engine = DefaultEngine.create(hadoopConf)
    val snapshot = Table.forPath(engine, tablePath).getSnapshotAsOfVersion(engine, snapshotVersion)
    new DeltaKernelSortedSliceSession(this, engine, snapshot)
  }

  override def open(
      slice: PlannedInputSlice,
      slotGroupId: Int,
      hadoopConf: Configuration
  ): CloseableSortedSliceIterator =
    openSession(hadoopConf).open(slice, slotGroupId)

  private[producer] def buildScan(
      engine: Engine,
      snapshot: io.delta.kernel.Snapshot,
      slice: PlannedInputSlice,
      slotGroupId: Option[Int],
      withReadSchema: Boolean
  ): io.delta.kernel.Scan = {
    val values = slotGroupId match {
      case Some(id) => slice.partitionValues + ("slot_group_id" -> id.toString)
      case None => slice.partitionValues
    }
    val filter = DeltaKernelSortedSliceSource.filterFor(filterTypes, values)
    val builder = snapshot.getScanBuilder(engine).withFilter(engine, filter)
    if (withReadSchema) {
      builder.withReadSchema(engine, DeltaKernelSortedSliceSource.readSchema).build()
    } else {
      builder.build()
    }
  }
}

private[producer] final class DeltaKernelSortedSliceSession(
    source: DeltaKernelSortedSliceSource,
    engine: Engine,
    snapshot: io.delta.kernel.Snapshot
) extends SortedSliceSession {

  override def open(
      slice: PlannedInputSlice,
      slotGroupId: Int
  ): CloseableSortedSliceIterator = {
    val scan = source.buildScan(engine, snapshot, slice, Some(slotGroupId), withReadSchema = true)

    if (scan.getRemainingFilter.isPresent) {
      throw new IllegalArgumentException(
        s"Delta Kernel returned a remaining filter for sorted-slice input; sourceTable=${source.tableIdentifier} " +
          s"snapshot=${source.snapshotVersion} ${slice.diagnosticLabel} slotGroupId=$slotGroupId"
      )
    }

    DeltaKernelSortedSliceSource.openSingleFileIterator(
      engine,
      scan,
      source.tableIdentifier,
      source.snapshotVersion,
      slice,
      slotGroupId
    )
  }

  override def close(): Unit = {}
}

private[producer] object DeltaKernelSortedSliceSource {
  private val logger = LoggerFactory.getLogger(DeltaKernelSortedSliceSource.getClass)

  private val RequiredColumns = Seq("slot_group_id", "key", "value")
  private val FilterTypeInt = "int"
  private val FilterTypeLong = "long"
  private val FilterTypeShort = "short"
  private val FilterTypeByte = "byte"
  private val FilterTypeBoolean = "boolean"
  private val FilterTypeString = "string"

  val readSchema: StructType = new StructType()
    .add("slot_group_id", IntegerType.INTEGER)
    .add("key", BinaryType.BINARY)
    .add("value", BinaryType.BINARY)

  def plan(
      spark: SparkSession,
      input: InputSlices,
      config: WriterConfig
  ): PlannedSortedSlices = {
    rejectRawPath(input.sourceTable)
    val tablePath = resolveDeltaTablePath(spark, input.sourceTable)
    val engine = DefaultEngine.create(spark.sparkContext.hadoopConfiguration)
    val table = Table.forPath(engine, tablePath)
    val snapshot = table.getLatestSnapshot(engine)
    val snapshotVersion = snapshot.getVersion(engine)
    val schema = snapshot.getSchema(engine)
    val partitionColumns = snapshot.getPartitionColumnNames(engine).asScala.toSet
    val schemaFields = schema.fields().asScala.map(field => field.getName -> field.getDataType).toMap

    validateSchema(input, config, schemaFields, partitionColumns)
    val filterTypes = buildFilterTypes(input, schemaFields)

    val plannedSlices = input.slices.zipWithIndex.map { case (slice, index) =>
      PlannedInputSlice(
        index = index,
        partitionValues = slice.partitionValues.map { case (key, value) => key.trim -> value.trim }
      )
    }

    val source = DeltaKernelSortedSliceSource(
      tableIdentifier = input.sourceTable,
      tablePath = tablePath,
      snapshotVersion = snapshotVersion,
      filterTypes = filterTypes
    )

    var plannedBytes = 0L
    var plannedFiles = 0
    plannedSlices.foreach { slice =>
      val scan = source.buildScan(engine, snapshot, slice, slotGroupId = None, withReadSchema = false)
      val filesBySlotGroup = scanSliceFiles(scan, engine, input.sourceTable, snapshotVersion, slice, config.numSlotGroups)
      filesBySlotGroup.foreach { case (slotGroupId, files) =>
        if (files.size > 1) {
          val examples = files.take(5).map(_.getPath).mkString(", ")
          throw new IllegalArgumentException(
            "Sorted-slice Delta input has more than one data file for a selected slice/slot group: " +
              s"sourceTable=${input.sourceTable} snapshot=$snapshotVersion ${slice.diagnosticLabel} " +
              s"slotGroupId=$slotGroupId fileCount=${files.size} exampleFiles=[$examples]"
          )
        }
        plannedFiles += files.size
        plannedBytes += files.iterator.map(_.getSize).sum
      }
    }

    logger.info(
      s"BRR sorted-slice Delta plan: sourceTable=${input.sourceTable} path=$tablePath " +
        s"snapshot=$snapshotVersion sliceCount=${plannedSlices.size} " +
        s"plannedFiles=$plannedFiles plannedBytes=$plannedBytes"
    )

    PlannedSortedSlices(
      input = input,
      source = source,
      slices = plannedSlices,
      snapshotId = snapshotVersion.toString,
      estimatedInputBytes = plannedBytes,
      plannedSliceFiles = plannedFiles
    )
  }

  private def rejectRawPath(sourceTable: String): Unit = {
    val trimmed = sourceTable.trim
    if (trimmed.startsWith("/") || trimmed.contains("://")) {
      throw new IllegalArgumentException(
        s"inputSlices.sourceTable must be a Delta table identifier, not a raw path: '$sourceTable'."
      )
    }
  }

  private def resolveDeltaTablePath(spark: SparkSession, sourceTable: String): String = {
    val quotedSourceTable = quoteMultipartIdentifier(sourceTable)
    val detail =
      try {
        spark.sql(s"DESCRIBE DETAIL $quotedSourceTable").head()
      } catch {
        case NonFatal(e) =>
          throw new IllegalArgumentException(
            s"Unable to resolve Delta table identifier '$sourceTable' with DESCRIBE DETAIL.",
            e
          )
      }
    val fieldNames = detail.schema.fieldNames.toSet
    if (!fieldNames.contains("location")) {
      throw new IllegalArgumentException(
        s"DESCRIBE DETAIL for '$sourceTable' did not return a location column."
      )
    }
    if (fieldNames.contains("format")) {
      val format = Option(detail.getAs[String]("format")).getOrElse("")
      if (!format.equalsIgnoreCase("delta")) {
        throw new IllegalArgumentException(
          s"inputSlices.sourceTable '$sourceTable' must resolve to a Delta table, got format '$format'."
        )
      }
    }
    Option(detail.getAs[String]("location")).map(_.trim).filter(_.nonEmpty).getOrElse {
      throw new IllegalArgumentException(s"DESCRIBE DETAIL for '$sourceTable' returned an empty location.")
    }
  }

  private def quoteMultipartIdentifier(identifier: String): String = {
    val parts = identifier.trim.split("\\.", -1).map(_.trim)
    if (parts.exists(_.isEmpty)) {
      throw new IllegalArgumentException(
        s"inputSlices.sourceTable must be a non-empty multipart table identifier, got '$identifier'."
      )
    }
    parts.map(part => s"`${part.replace("`", "``")}`").mkString(".")
  }

  private def validateSchema(
      input: InputSlices,
      config: WriterConfig,
      schemaFields: Map[String, DataType],
      partitionColumns: Set[String]
  ): Unit = {
    RequiredColumns.foreach { column =>
      if (!schemaFields.contains(column)) {
        throw new IllegalArgumentException(
          s"Sorted-slice source table '${input.sourceTable}' is missing required column '$column'."
        )
      }
    }
    requireType(input.sourceTable, "slot_group_id", schemaFields("slot_group_id"), IntegerType.INTEGER)
    requireType(input.sourceTable, "key", schemaFields("key"), BinaryType.BINARY)
    requireType(input.sourceTable, "value", schemaFields("value"), BinaryType.BINARY)

    if (!partitionColumns.contains("slot_group_id")) {
      throw new IllegalArgumentException(
        s"Sorted-slice Delta source '${input.sourceTable}' must be partitioned by slot_group_id."
      )
    }

    input.slices.zipWithIndex.foreach { case (slice, index) =>
      slice.partitionValues.keys.foreach { key =>
        if (!partitionColumns.contains(key)) {
          throw new IllegalArgumentException(
            s"inputSlices.slices[$index].partitionValues key '$key' is not a partition column " +
              s"of '${input.sourceTable}'. Partition columns: ${partitionColumns.toSeq.sorted.mkString(", ")}"
          )
        }
      }
      if (slice.partitionValues.contains("slot_group_id")) {
        throw new IllegalArgumentException(
          s"inputSlices.slices[$index].partitionValues must not include slot_group_id; " +
            "the datasource adds one slot-group filter per export task."
        )
      }
    }

    if (config.numSlotGroups <= 0) {
      throw new IllegalArgumentException("numSlotGroups must be positive.")
    }
  }

  private def requireType(
      sourceTable: String,
      column: String,
      actual: DataType,
      expected: DataType
  ): Unit = {
    if (!actual.equivalent(expected)) {
      throw new IllegalArgumentException(
        s"Sorted-slice source table '$sourceTable' column '$column' must be $expected, got $actual."
      )
    }
  }

  private def buildFilterTypes(
      input: InputSlices,
      schemaFields: Map[String, DataType]
  ): Map[String, String] = {
    val filterColumns = input.slices.iterator.flatMap(_.partitionValues.keys).toSet + "slot_group_id"
    filterColumns.map { column =>
      val dataType = schemaFields.getOrElse(
        column,
        throw new IllegalArgumentException(
          s"Sorted-slice source table '${input.sourceTable}' is missing filter column '$column'."
        )
      )
      column -> filterTypeFor(input.sourceTable, column, dataType)
    }.toMap
  }

  private def filterTypeFor(sourceTable: String, column: String, dataType: DataType): String = {
    dataType match {
      case t if t.equivalent(IntegerType.INTEGER) => FilterTypeInt
      case t if t.equivalent(LongType.LONG) => FilterTypeLong
      case t if t.equivalent(ShortType.SHORT) => FilterTypeShort
      case t if t.equivalent(ByteType.BYTE) => FilterTypeByte
      case t if t.equivalent(BooleanType.BOOLEAN) => FilterTypeBoolean
      case _: StringType => FilterTypeString
      case t if t.equivalent(StringType.STRING) => FilterTypeString
      case other =>
        throw new IllegalArgumentException(
          s"Partition column '$column' in sorted-slice source table '$sourceTable' " +
            s"has unsupported type $other for sorted-slice filtering."
        )
    }
  }

  private def scanSliceFiles(
      scan: Scan,
      engine: Engine,
      sourceTable: String,
      snapshotVersion: Long,
      slice: PlannedInputSlice,
      numSlotGroups: Int
  ): Map[Int, Seq[FileStatus]] = {
    val out = mutable.Map.empty[Int, mutable.ArrayBuffer[FileStatus]]
    val batches = scan.getScanFiles(engine)
    try {
      while (batches.hasNext) {
        val batch = batches.next()
        val rows = batch.getRows()
        try {
          while (rows.hasNext) {
            val row = rows.next()
            val partitionValues = InternalScanFileUtils.getPartitionValues(row).asScala
            val rawSlotGroupId = partitionValues.getOrElse(
              "slot_group_id",
              throw new IllegalArgumentException(
                "Sorted-slice Delta scan file is missing slot_group_id partition metadata: " +
                  s"sourceTable=$sourceTable snapshot=$snapshotVersion ${slice.diagnosticLabel}"
              )
            )
            val slotGroupId =
              try {
                rawSlotGroupId.toInt
              } catch {
                case e: NumberFormatException =>
                  throw new IllegalArgumentException(
                    "Sorted-slice Delta scan file has invalid slot_group_id partition metadata: " +
                      s"sourceTable=$sourceTable snapshot=$snapshotVersion ${slice.diagnosticLabel} " +
                      s"slotGroupId=$rawSlotGroupId",
                    e
                  )
              }
            if (slotGroupId < 0 || slotGroupId >= numSlotGroups) {
              throw new IllegalArgumentException(
                "Sorted-slice Delta scan file has out-of-range slot_group_id partition metadata: " +
                  s"sourceTable=$sourceTable snapshot=$snapshotVersion ${slice.diagnosticLabel} " +
                  s"slotGroupId=$slotGroupId numSlotGroups=$numSlotGroups"
              )
            }
            out.getOrElseUpdate(slotGroupId, mutable.ArrayBuffer.empty[FileStatus]) +=
              InternalScanFileUtils.getAddFileStatus(row)
          }
        } finally {
          rows.close()
        }
      }
    } finally {
      batches.close()
    }
    out.iterator.map { case (slotGroupId, files) => slotGroupId -> files.toSeq }.toMap
  }

  private def filterFor(
      filterTypes: Map[String, String],
      values: Map[String, String]
  ): Predicate = {
    val predicates = values.toSeq.sortBy(_._1).map { case (column, value) =>
      val filterType = filterTypes.getOrElse(
        column,
        throw new IllegalArgumentException(s"Unknown filter column '$column'.")
      )
      new Predicate("=", new Column(column), literalFor(column, filterType, value))
    }
    predicates.reduceLeft[Predicate] { case (left, right) => new And(left, right) }
  }

  private def literalFor(column: String, filterType: String, raw: String): Literal = {
    try {
      filterType match {
        case FilterTypeInt => Literal.ofInt(raw.toInt)
        case FilterTypeLong => Literal.ofLong(raw.toLong)
        case FilterTypeShort => Literal.ofShort(raw.toShort)
        case FilterTypeByte => Literal.ofByte(raw.toByte)
        case FilterTypeBoolean => Literal.ofBoolean(raw.toBoolean)
        case FilterTypeString => Literal.ofString(raw)
        case other =>
          throw new IllegalArgumentException(
            s"Partition column '$column' has unsupported filter type '$other' for sorted-slice filtering."
          )
      }
    } catch {
      case e: NumberFormatException =>
        throw new IllegalArgumentException(
          s"Partition value '$raw' for column '$column' cannot be parsed as $filterType.",
          e
        )
      case e: IllegalArgumentException if filterType == FilterTypeBoolean =>
        throw new IllegalArgumentException(
          s"Partition value '$raw' for column '$column' cannot be parsed as $filterType.",
          e
        )
    }
  }

  private[producer] def openSingleFileIterator(
      engine: Engine,
      scan: Scan,
      tableIdentifier: String,
      snapshotVersion: Long,
      slice: PlannedInputSlice,
      slotGroupId: Int
  ): CloseableSortedSliceIterator = {
    val scanFiles = scan.getScanFiles(engine)
    var scanFileRows: CloseableIterator[KernelRow] = null
    var scanFileRow: KernelRow = null
    var physical: CloseableIterator[ColumnarBatch] = null
    var logical: CloseableIterator[FilteredColumnarBatch] = null

    try {
      while (scanFiles.hasNext && scanFileRow == null) {
        val batch = scanFiles.next()
        scanFileRows = batch.getRows()
        if (scanFileRows.hasNext) {
          scanFileRow = scanFileRows.next()
        } else {
          scanFileRows.close()
          scanFileRows = null
        }
      }

      if (scanFileRow == null) {
        scanFiles.close()
        CloseableSortedSliceIterator.empty
      } else {
        val scanState = scan.getScanState(engine)
        val physicalReadSchema = ScanStateRow.getPhysicalDataReadSchema(engine, scanState)
        val fileStatus = InternalScanFileUtils.getAddFileStatus(scanFileRow)
        assertNoAdditionalScanFiles(
          scanFiles,
          scanFileRows,
          fileStatus,
          tableIdentifier,
          snapshotVersion,
          slice,
          slotGroupId
        )
        physical = engine.getParquetHandler.readParquetFiles(
          singleCloseableIterator(fileStatus),
          physicalReadSchema,
          Optional.empty[Predicate]()
        )
        logical = Scan.transformPhysicalData(engine, scanState, scanFileRow, physical)

        new DeltaKernelKvIterator(
          logical,
          physical,
          scanFileRows,
          scanFiles,
          tableIdentifier,
          snapshotVersion,
          slice,
          slotGroupId
        )
      }
    } catch {
      case NonFatal(e) =>
        val context =
          s"sourceTable=$tableIdentifier snapshot=$snapshotVersion ${slice.diagnosticLabel} " +
            s"slotGroupId=$slotGroupId"
        if (logical != null) {
          SortedSliceExport.closeQuietly(logical, s"delta logical iterator $context")
        }
        if (physical != null) {
          SortedSliceExport.closeQuietly(physical, s"delta physical iterator $context")
        }
        if (scanFileRows != null) {
          SortedSliceExport.closeQuietly(scanFileRows, s"delta scan-file rows $context")
        }
        SortedSliceExport.closeQuietly(scanFiles, s"delta scan files $context")
        throw e
    }
  }

  private def assertNoAdditionalScanFiles(
      scanFiles: CloseableIterator[FilteredColumnarBatch],
      scanFileRows: CloseableIterator[KernelRow],
      firstFileStatus: FileStatus,
      tableIdentifier: String,
      snapshotVersion: Long,
      slice: PlannedInputSlice,
      slotGroupId: Int
  ): Unit = {
    def fail(secondFileStatus: FileStatus): Nothing = {
      val examples = Seq(firstFileStatus, secondFileStatus).map(_.getPath).mkString(", ")
      throw new IllegalArgumentException(
        "Sorted-slice Delta input has more than one data file for a selected slice/slot group: " +
          s"sourceTable=$tableIdentifier snapshot=$snapshotVersion ${slice.diagnosticLabel} " +
          s"slotGroupId=$slotGroupId fileCountAtLeast=2 exampleFiles=[$examples]"
      )
    }

    if (scanFileRows != null && scanFileRows.hasNext) {
      fail(InternalScanFileUtils.getAddFileStatus(scanFileRows.next()))
    }

    while (scanFiles.hasNext) {
      val batch = scanFiles.next()
      val rows = batch.getRows()
      try {
        if (rows.hasNext) {
          fail(InternalScanFileUtils.getAddFileStatus(rows.next()))
        }
      } finally {
        SortedSliceExport.closeQuietly(
          rows,
          s"delta scan-file rows sourceTable=$tableIdentifier snapshot=$snapshotVersion " +
            s"${slice.diagnosticLabel} slotGroupId=$slotGroupId"
        )
      }
    }
  }

  private def singleCloseableIterator[A](value: A): CloseableIterator[A] =
    new CloseableIterator[A] {
      private var consumed = false

      override def hasNext: Boolean = !consumed

      override def next(): A = {
        if (!hasNext) throw new NoSuchElementException("singleCloseableIterator exhausted")
        consumed = true
        value
      }

      override def close(): Unit = {}
    }

  private final class DeltaKernelKvIterator(
      logical: CloseableIterator[FilteredColumnarBatch],
      physical: CloseableIterator[ColumnarBatch],
      scanFileRows: CloseableIterator[KernelRow],
      scanFiles: CloseableIterator[FilteredColumnarBatch],
      tableIdentifier: String,
      snapshotVersion: Long,
      slice: PlannedInputSlice,
      slotGroupId: Int
  ) extends CloseableSortedSliceIterator {
    private var currentBatch: FilteredColumnarBatch = null
    private var currentIndex = 0
    private var nextRow: SortedSliceRow = null
    private var exhausted = false
    private var closed = false

    override def hasNext: Boolean = {
      loadNext()
      nextRow != null
    }

    override def next(): SortedSliceRow = {
      if (!hasNext) throw new NoSuchElementException("No Delta sorted-slice rows remain")
      val row = nextRow
      nextRow = null
      row
    }

    private def loadNext(): Unit = {
      if (nextRow != null || exhausted) return

      try {
        while (nextRow == null && !exhausted) {
          if (currentBatch == null || currentIndex >= currentBatch.getData.getSize) {
            if (logical.hasNext) {
              currentBatch = logical.next()
              currentIndex = 0
            } else {
              exhausted = true
              close()
              return
            }
          }

          val data = currentBatch.getData
          val rowIndex = currentIndex
          currentIndex += 1

          if (isSelected(currentBatch.getSelectionVector, rowIndex)) {
            val slotVector = data.getColumnVector(data.getSchema.indexOf("slot_group_id"))
            val keyVector = data.getColumnVector(data.getSchema.indexOf("key"))
            val valueVector = data.getColumnVector(data.getSchema.indexOf("value"))

            if (slotVector.isNullAt(rowIndex) || slotVector.getInt(rowIndex) != slotGroupId) {
              val actual =
                if (slotVector.isNullAt(rowIndex)) "null" else slotVector.getInt(rowIndex).toString
              throw new IllegalArgumentException(
                s"Delta sorted-slice row has slot_group_id=$actual but task is writing slotGroupId=$slotGroupId: " +
                  s"sourceTable=$tableIdentifier snapshot=$snapshotVersion ${slice.diagnosticLabel}"
              )
            }

            val key =
              if (keyVector.isNullAt(rowIndex)) null else keyVector.getBinary(rowIndex).clone()
            val value =
              if (valueVector.isNullAt(rowIndex)) null else valueVector.getBinary(rowIndex).clone()
            nextRow = SortedSliceRow(key, value)
          }
        }
      } catch {
        case NonFatal(e) =>
          close()
          throw e
      }
    }

    private def isSelected(selectionVector: Optional[ColumnVector], rowIndex: Int): Boolean =
      !selectionVector.isPresent ||
        (!selectionVector.get().isNullAt(rowIndex) && selectionVector.get().getBoolean(rowIndex))

    override def close(): Unit = {
      if (closed) return
      closed = true
      val context =
        s"sourceTable=$tableIdentifier snapshot=$snapshotVersion ${slice.diagnosticLabel} " +
          s"slotGroupId=$slotGroupId"
      SortedSliceExport.closeQuietly(logical, s"delta logical iterator $context")
      SortedSliceExport.closeQuietly(physical, s"delta physical iterator $context")
      if (scanFileRows != null) {
        SortedSliceExport.closeQuietly(scanFileRows, s"delta scan-file rows $context")
      }
      SortedSliceExport.closeQuietly(scanFiles, s"delta scan files $context")
    }
  }
}
