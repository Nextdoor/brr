ThisBuild / version := "0.1.0-SNAPSHOT"
ThisBuild / organization := "com.brr"

val spark4Profile = ("4", "4.0.1", "2.13.16", "3.4.0")
val spark35Profile = ("3.5", "3.5.0", "2.12.18", "3.3.4")

val sparkProfile = sys.props.get("brr.spark.profile").map(_.trim).getOrElse("4")

val selectedSparkProfile = sparkProfile match {
  case "4" | "4.0" | "4.0.1" => spark4Profile
  case "3" | "3.5" | "3.5.0" => spark35Profile
  case other =>
    throw new IllegalArgumentException(
      s"Unsupported brr.spark.profile '$other'. Use one of: 4, 4.0.1, 3.5, 3.5.0"
    )
}

val selectedProfileId = selectedSparkProfile._1
val selectedSparkVersion = selectedSparkProfile._2
val selectedScalaVersion = selectedSparkProfile._3
val selectedHadoopVersion = selectedSparkProfile._4

ThisBuild / scalaVersion := selectedScalaVersion
ThisBuild / crossScalaVersions := Seq(spark35Profile._3, spark4Profile._3).distinct

// Spark bundles json4s, but we keep explicit json4s for manifest serialization.
val json4sVersion = "3.7.0-M11"
val deltaKernelVersion = "3.3.1"

Global / onLoadMessage :=
  s"Using Spark $selectedSparkVersion with Scala $selectedScalaVersion " +
    s"(profile $selectedProfileId). Override via -Dbrr.spark.profile=3.5|4"

// Pin bytecode/API to Java 8 so the producer JAR loads on older Databricks
// runtime JVMs (DBR 11.x and earlier). Without -release, the build JDK's
// default target leaks through and code like ByteBuffer.clear() — whose
// return type was narrowed via covariant override in JDK 9 — yields
// NoSuchMethodError at runtime on JDK 8.
val javaRelease = "8"

lazy val root = (project in file("."))
  .settings(
    name := "brr-producer",
    scalacOptions ++= Seq("-release", javaRelease),
    javacOptions ++= Seq("--release", javaRelease),
    libraryDependencies ++= Seq(
      // Core dependencies
      "org.apache.spark" %% "spark-sql" % selectedSparkVersion % Provided,
      // Provided: spark-core depends on zstd-jni, so every Spark/Databricks
      // runtime ships it on the executor classpath (DBR 11.x+: 1.5.2+; the
      // ZstdCompressCtx APIs we use are stable since 1.5.0). Must not be
      // bundled in the assembly: JNI native-method registration is bound to
      // the package name so shading breaks it, and a second unshaded copy
      // races the runtime's on native-library extraction.
      "com.github.luben" % "zstd-jni" % "1.5.5-4" % Provided,
      "org.rocksdb" % "rocksdbjni" % "8.8.1",
      "org.json4s" %% "json4s-jackson" % json4sVersion,
      "io.delta" % "delta-kernel-api" % deltaKernelVersion,
      // Keep Delta Kernel's Parquet reader private to the assembly. Delta Kernel
      // defaults ships org.apache.parquet.hadoop.ParquetRecordReaderWrapper,
      // which extends package-private parquet-hadoop internals; if those classes
      // are split between the BRR JAR and Databricks' Spark classloader, executor
      // reads fail with IllegalAccessError.
      ("io.delta" % "delta-kernel-defaults" % deltaKernelVersion)
        .exclude("org.apache.hadoop", "hadoop-client-runtime"),

      // S3 support via Hadoop
      "org.apache.hadoop" % "hadoop-aws" % selectedHadoopVersion % Provided,
      "com.amazonaws" % "aws-java-sdk-bundle" % "1.12.262" % Provided,

      // Hive UDF interfaces. Provided at runtime by Databricks/Spark.
      // - hive-exec "core" classifier: GenericUDF + ql.exec classes, without
      //   the bundled deps that the default hive-exec JAR ships (notably an
      //   unshaded commons-lang3 that clashes with Spark's).
      // - hive-serde: serde2 ObjectInspector hierarchy.
      // - hive-common: HiveBaseChar et al, referenced from serde2.
      // All intransitive to avoid pentaho-aggdesigner (not on Maven Central).
      ("org.apache.hive" % "hive-exec" % "2.3.9" % Provided classifier "core").intransitive(),
      ("org.apache.hive" % "hive-serde" % "2.3.9" % Provided).intransitive(),
      ("org.apache.hive" % "hive-common" % "2.3.9" % Provided).intransitive(),

      // Test dependencies
      "org.scalatest" %% "scalatest" % "3.2.17" % Test,
      "redis.clients" % "jedis" % "5.2.0" % Test,
      "org.apache.spark" %% "spark-sql" % selectedSparkVersion % Test,
      "org.apache.hadoop" % "hadoop-aws" % selectedHadoopVersion % Test,
      "com.amazonaws" % "aws-java-sdk-bundle" % "1.12.262" % Test,
      ("org.apache.hive" % "hive-exec" % "2.3.9" % Test classifier "core").intransitive(),
      ("org.apache.hive" % "hive-serde" % "2.3.9" % Test).intransitive(),
      ("org.apache.hive" % "hive-common" % "2.3.9" % Test).intransitive(),

      // LocalStack integration tests
      "com.dimafeng" %% "testcontainers-scala-scalatest" % "0.41.0" % Test,
      "com.dimafeng" %% "testcontainers-scala-localstack-v2" % "0.41.0" % Test,
      "software.amazon.awssdk" % "s3" % "2.23.19" % Test
    ),
    // Assembly settings for fat JAR
    assembly / assemblyJarName := "brr-producer-assembly.jar",
    assembly / assemblyMergeStrategy := {
      case PathList("META-INF", "services", xs @ _*) => MergeStrategy.concat
      case PathList("META-INF", xs @ _*) => MergeStrategy.discard
      case x => MergeStrategy.first
    },
    assembly / assemblyShadeRules := Seq(
      ShadeRule.rename("org.apache.parquet.**" -> "com.brr.shaded.org.apache.parquet.@1").inAll
    ),
    // Test settings
    Test / fork := true,
    Test / javaOptions ++= Seq(
      "-Xmx2g",
      "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
      "--add-opens=java.base/java.lang=ALL-UNNAMED",
      "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
      "--add-opens=java.base/java.util=ALL-UNNAMED"
    )
  )
