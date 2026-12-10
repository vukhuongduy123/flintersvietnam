package duyvu.flintersvietnam

import com.github.ajalt.clikt.core.CliktCommand
import com.github.ajalt.clikt.core.main
import com.github.ajalt.clikt.parameters.groups.OptionGroup
import com.github.ajalt.clikt.parameters.groups.provideDelegate
import com.github.ajalt.clikt.parameters.options.default
import com.github.ajalt.clikt.parameters.options.option
import com.github.ajalt.clikt.parameters.options.required
import java.nio.file.Path
import java.time.Duration
import java.time.Instant
import java.util.logging.Logger

class InputOptions : OptionGroup() {
  val input: String by option().required()
  val output: String by option().default("/")

  override fun toString(): String {
    return "InputOptions(input='$input', output='$output')"
  }
}

class CommandRunner(private val processor: CampaignCsvProcessor) : CliktCommand() {
  private val logger = Logger.getLogger(javaClass.name)
  private val opts by InputOptions()

  override fun run() {
    logger.info { "Running campaign CSV processing with input $opts " }
    val start = Instant.now()
    val total = processor.process(Path.of(opts.input), Path.of(opts.output))
    val end = Instant.now()
    logger.info { "Finished processing in ${Duration.between(start, end).toMillis()}ms" }
    logger.info {
      "Finished processing with total $total rows, speed ${total / Duration.between(start, end).toSeconds()} rows/second"
    }
  }
}

fun main(args: Array<String>) = CommandRunner(CampaignCsvProcessor()).main(args)
