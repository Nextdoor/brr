package com.brr.producer

import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.sql.SparkSession

import java.net.URI
import java.util.Locale
import scala.collection.mutable

private[producer] object DataSourceOptionUtils {

  def normalize(parameters: Map[String, String]): Map[String, String] = {
    val canonical = mutable.Map.empty[String, (String, String)]

    parameters.iterator.foreach { case (rawKey, rawValue) =>
      val key = canonicalizeKey(rawKey)
      val value = rawValue.trim
      canonical.get(key) match {
        case Some((existingValue, existingRawKey)) if existingValue != value =>
          throw new IllegalArgumentException(
            s"Conflicting values for options '$existingRawKey' and '$rawKey': " +
              s"'$existingValue' vs '$value'."
          )
        case _ =>
          canonical.update(key, (value, rawKey))
      }
    }

    canonical.iterator.map { case (key, (value, _)) => key -> value }.toMap
  }

  def requiredOption(options: Map[String, String], key: String): String =
    options.get(key).map(_.trim).filter(_.nonEmpty).getOrElse {
      throw new IllegalArgumentException(s"Missing required option '$key'.")
    }

  def validateSupportedOptions(options: Map[String, String], supportedOptions: Set[String]): Unit = {
    val unsupported = options.keySet.diff(supportedOptions)
    if (unsupported.nonEmpty) {
      val names = unsupported.toSeq.sorted.mkString(", ")
      val supported = supportedOptions.toSeq.sorted.mkString(", ")
      throw new IllegalArgumentException(
        s"Unknown option(s): $names. Supported options: $supported."
      )
    }
  }

  def optionalString(options: Map[String, String], keys: String*): Option[String] =
    firstOption(options, keys: _*).map(_.trim).filter(_.nonEmpty)

  def optionalInt(options: Map[String, String], keys: String*): Option[Int] =
    firstOption(options, keys: _*).map(raw =>
      try {
        raw.trim.toInt
      } catch {
        case _: NumberFormatException =>
          throw new IllegalArgumentException(
            s"Option '${keys.head}' must be an integer, got '$raw'."
          )
      }
    )

  def optionalBoolean(options: Map[String, String], keys: String*): Option[Boolean] =
    firstOption(options, keys: _*).map(raw =>
      raw.trim.toLowerCase(Locale.ROOT) match {
        case "true"  => true
        case "false" => false
        case _ =>
          throw new IllegalArgumentException(
            s"Option '${keys.head}' must be a boolean (true or false), got '$raw'."
          )
      }
    )

  def optionalLong(options: Map[String, String], keys: String*): Option[Long] =
    firstOption(options, keys: _*).map(raw =>
      try {
        raw.trim.toLong
      } catch {
        case _: NumberFormatException =>
          throw new IllegalArgumentException(
            s"Option '${keys.head}' must be a long, got '$raw'."
          )
      }
    )

  def firstOption(options: Map[String, String], keys: String*): Option[String] =
    keys.iterator.map(canonicalizeKey).flatMap(options.get).toSeq.headOption

  def canonicalizeKey(key: String): String =
    key.toLowerCase(Locale.ROOT).replace("_", "").replace("-", "")

  def formatOptions(options: Map[String, String]): String =
    options.toSeq
      .sortBy(_._1)
      .map { case (key, value) => s"$key=$value" }
      .mkString(", ")

  def outputPathExists(spark: SparkSession, outputPath: String): Boolean = {
    val fs = FileSystem.get(new URI(outputPath), spark.sparkContext.hadoopConfiguration)
    fs.exists(new Path(outputPath))
  }
}
