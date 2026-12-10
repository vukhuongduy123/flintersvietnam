package duyvu.flintersvietnam

import de.siegmar.fastcsv.reader.CsvReader
import de.siegmar.fastcsv.reader.HeaderValidator
import de.siegmar.fastcsv.reader.NamedCsvRecord
import de.siegmar.fastcsv.reader.NamedCsvRecordHandler
import de.siegmar.fastcsv.writer.CsvWriter
import java.math.BigDecimal
import java.math.RoundingMode
import java.nio.file.Files
import java.nio.file.Path
import java.util.Locale

private data class Accumulator(
  var impressions: Long = 0L,
  var clicks: Long = 0L,
  var conversions: Long = 0L,
  var spendCents: BigDecimal = BigDecimal(0L),
)

class CampaignCsvProcessor {
  private val requiredHeaders =
    arrayOf("campaign_id", "date", "impressions", "clicks", "spend", "conversions")

  fun process(inputPath: Path, outputPath: Path): Int {
    require(Files.isRegularFile(inputPath)) { "Input file does not exist: $inputPath" }

    val campaigns = HashMap<String, Accumulator>()
    val handler =
      NamedCsvRecordHandler.of { builder ->
        builder.headerValidator(HeaderValidator.containsAtLeast(*requiredHeaders))
      }

    var totalProcessedRow = 0

    CsvReader.builder().build(handler, inputPath).use { csv ->
      for (record in csv) {
        totalProcessedRow += 1
        accumulate(record, campaigns)
      }
    }

    Files.createDirectories(outputPath)
    writeTop10Ctr(outputPath.resolve("top10_ctr.csv"), campaigns)
    writeTop10Cpa(outputPath.resolve("top10_cpa.csv"), campaigns)

    return totalProcessedRow
  }

  private fun accumulate(record: NamedCsvRecord, campaigns: MutableMap<String, Accumulator>) {
    val campaignId = record.getField("campaign_id").trim()
    val impressions = record.getField("impressions").toLong()
    val clicks = record.getField("clicks").toLong()
    val spendCents = BigDecimal(record.getField("spend"))
    val conversions = record.getField("conversions").toLong()

    val acc = campaigns.getOrPut(campaignId) { Accumulator() }
    acc.impressions = Math.addExact(acc.impressions, impressions)
    acc.clicks = Math.addExact(acc.clicks, clicks)
    acc.spendCents = acc.spendCents.plus(spendCents)
    acc.conversions = Math.addExact(acc.conversions, conversions)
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
