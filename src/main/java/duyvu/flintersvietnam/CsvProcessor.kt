package duyvu.flintersvietnam

import de.siegmar.fastcsv.reader.CsvReader
import de.siegmar.fastcsv.reader.HeaderValidator
import de.siegmar.fastcsv.reader.NamedCsvRecord
import de.siegmar.fastcsv.reader.NamedCsvRecordHandler
import de.siegmar.fastcsv.writer.CsvWriter
import java.io.IOException
import java.math.BigDecimal
import java.math.RoundingMode
import java.nio.file.Files
import java.nio.file.InvalidPathException
import java.nio.file.Path
import java.util.Locale
import java.util.concurrent.atomic.LongAdder
import java.util.logging.Level
import java.util.logging.Logger

private data class Accumulator(
  var impressions: Long = 0L,
  var clicks: Long = 0L,
  var conversions: Long = 0L,
  var spendCents: BigDecimal = BigDecimal(0L),
)

class CampaignCsvProcessor {
  private val logger = Logger.getLogger(javaClass.name)
  private val skippedRows = LongAdder()

  private val requiredHeaders =
    arrayOf("campaign_id", "date", "impressions", "clicks", "spend", "conversions")

  fun process(inputPath: Path, outputPath: Path): Int {
    validateInputFile(inputPath)
    validateOutputPath(outputPath)

    val campaigns = HashMap<String, Accumulator>()
    val handler =
      NamedCsvRecordHandler.of { builder ->
        builder.headerValidator(HeaderValidator.containsAtLeast(*requiredHeaders))
      }

    var totalProcessedRow = 0

    try {
      CsvReader.builder().build(handler, inputPath).use { csv ->
        for (record in csv) {
          if (accumulate(record, campaigns)) {
            totalProcessedRow += 1
          } else {
            skippedRows.increment()
          }
        }
      }
    } catch (e: IOException) {
      throw IllegalStateException("I/O error while reading input CSV: $inputPath", e)
    }

    if (skippedRows.sum() > 0L) {
      logger.warning("Completed processing with ${skippedRows.sum()} skipped malformed row(s).")
    }

    try {
      Files.createDirectories(outputPath)
      writeTop10Ctr(outputPath.resolve("top10_ctr.csv"), campaigns)
      writeTop10Cpa(outputPath.resolve("top10_cpa.csv"), campaigns)
    } catch (e: IOException) {
      throw IllegalStateException("Failed to write output CSV files to: $outputPath", e)
    }

    return totalProcessedRow
  }

  private fun validateInputFile(inputPath: Path) {
    require(Files.exists(inputPath)) { "Input file does not exist: $inputPath" }
    require(Files.isRegularFile(inputPath)) { "Input path is not a regular file: $inputPath" }
    require(Files.isReadable(inputPath)) { "Input file is not readable: $inputPath" }
    require(Files.size(inputPath) > 0L) { "Input file is empty: $inputPath" }
  }

  private fun validateOutputPath(outputPath: Path) {
    if (Files.exists(outputPath)) {
      require(Files.isDirectory(outputPath)) {
        "Output path exists and is not a directory: $outputPath"
      }
    } else {
      try {
        outputPath.toString()
      } catch (e: InvalidPathException) {
        throw IllegalArgumentException("Invalid output path: $outputPath", e)
      }
    }
  }

  private fun accumulate(
    record: NamedCsvRecord,
    campaigns: MutableMap<String, Accumulator>,
  ): Boolean {
    return try {
      val rawCampaignId = record.getField("campaign_id")
      val campaignId = rawCampaignId.trim()
      if (campaignId.isEmpty()) {
        logger.fine("Skipping row ${record.startingLineNumber}: blank campaign_id")
        return false
      }

      val impressions = parseNonNegativeLong(record.getField("impressions"), "impressions")
      val clicks = parseNonNegativeLong(record.getField("clicks"), "clicks")
      val conversions = parseNonNegativeLong(record.getField("conversions"), "conversions")
      val spendCents = parseSpendToCents(record.getField("spend"))

      if (clicks > impressions) {
        logger.fine(
          "Skipping row ${record.startingLineNumber} for campaign '$campaignId': clicks ($clicks) > impressions ($impressions)"
        )
        return false
      }

      val acc = campaigns.getOrPut(campaignId) { Accumulator() }
      acc.impressions = Math.addExact(acc.impressions, impressions)
      acc.clicks = Math.addExact(acc.clicks, clicks)
      acc.conversions = Math.addExact(acc.conversions, conversions)
      acc.spendCents = acc.spendCents.add(spendCents)

      true
    } catch (e: IllegalArgumentException) {
      logger.log(Level.FINE, "Skipping malformed row ${record.startingLineNumber}: ${e.message}", e)
      false
    } catch (e: ArithmeticException) {
      logger.log(
        Level.WARNING,
        "Skipping row ${record.startingLineNumber} due to numeric overflow",
        e,
      )
      false
    } catch (e: RuntimeException) {
      logger.log(Level.WARNING, "Skipping unexpected row ${record.startingLineNumber}", e)
      false
    }
  }

  private fun parseNonNegativeLong(raw: String?, fieldName: String): Long {
    val trimmed = raw?.trim().orEmpty()
    require(trimmed.isNotEmpty()) { "Missing $fieldName" }
    val value =
      trimmed.toLongOrNull() ?: throw IllegalArgumentException("Invalid $fieldName: '$trimmed'")
    require(value >= 0L) { "Negative $fieldName not allowed: $value" }
    return value
  }

  private fun parseSpendToCents(raw: String?): BigDecimal {
    val trimmed = raw?.trim().orEmpty()
    require(trimmed.isNotEmpty()) { "Missing spend" }
    val parsed =
      try {
        BigDecimal(trimmed)
      } catch (e: NumberFormatException) {
        throw IllegalArgumentException("Invalid spend value: '$trimmed'", e)
      }
    require(parsed >= BigDecimal.ZERO) { "Negative spend not allowed: $parsed" }
    // Convert spend in dollars to cents so downstream movePointLeft(2) yields exact dollars
    return parsed.multiply(BigDecimal.valueOf(100))
  }

  private fun writeTop10Ctr(output: Path, campaigns: Map<String, Accumulator>) {
    val top10 =
      campaigns.entries
        .sortedWith(
          compareByDescending<Map.Entry<String, Accumulator>> {
              if (it.value.impressions == 0L) 0.0
              else it.value.clicks.toDouble() / it.value.impressions
            }
            .thenBy { it.key }
        )
        .take(10)

    writeCsv(output, top10)
  }

  private fun writeTop10Cpa(output: Path, campaigns: Map<String, Accumulator>) {
    val top10 =
      campaigns.entries
        .asSequence()
        .filter { it.value.conversions > 0L }
        .sortedWith(
          compareBy<Map.Entry<String, Accumulator>> {
              it.value.spendCents.divide(
                BigDecimal.valueOf(it.value.conversions),
                RoundingMode.HALF_UP,
              )
            }
            .thenBy { it.key }
        )
        .take(10)
        .toList()

    writeCsv(output, top10)
  }

  private fun writeCsv(output: Path, entries: List<Map.Entry<String, Accumulator>>) {
    CsvWriter.builder().build(output).use { writer ->
      writer.writeRecord(
        "campaign_id",
        "total_impressions",
        "total_clicks",
        "total_spend",
        "total_conversions",
        "CTR",
        "CPA",
      )

      for ((campaignId, a) in entries) {
        val ctr = if (a.impressions == 0L) 0.0 else a.clicks.toDouble() / a.impressions

        val spend = a.spendCents.movePointLeft(2).setScale(2, RoundingMode.HALF_UP)

        val cpa =
          if (a.conversions == 0L) ""
          else spend.divide(a.conversions.toBigDecimal(), 2, RoundingMode.HALF_UP).toPlainString()

        writer.writeRecord(
          campaignId,
          a.impressions.toString(),
          a.clicks.toString(),
          spend.toPlainString(),
          a.conversions.toString(),
          String.format(Locale.ROOT, "%.4f", ctr),
          cpa,
        )
      }
    }
  }
}
