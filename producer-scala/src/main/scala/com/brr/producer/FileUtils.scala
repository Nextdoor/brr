package com.brr.producer

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileAlreadyExistsException, FileSystem, Path}

import java.io.{File, FileInputStream, FileOutputStream}
import java.security.MessageDigest

/**
 * Shared file I/O utilities used by BrrWriter.
 */
private[producer] object FileUtils {

  private val BufferSize = 65536 // 64KB

  /** Normalize `s3a://` scheme to `s3://` for AWS SDK compatibility. */
  def normalizePath(path: Path): String =
    path.toString.replaceFirst("^s3a://", "s3://")

  /** Download a file from any Hadoop-compatible filesystem to a local temp file. */
  def downloadToLocal(path: String, hadoopConf: Configuration): File = {
    val srcPath = new Path(path)
    val fs = srcPath.getFileSystem(hadoopConf)
    val tempFile = File.createTempFile("brr-sst-dl-", ".sst")
    tempFile.deleteOnExit()

    val in = fs.open(srcPath)
    try {
      val out = new FileOutputStream(tempFile)
      try {
        streamCopy(in, out)
      } finally {
        out.close()
      }
    } finally {
      in.close()
    }
    tempFile
  }

  /** Copy a local file to a Hadoop filesystem destination without deleting the source. */
  def copyLocalToRemote(
      localFile: File,
      destPath: Path,
      fs: FileSystem,
      overwrite: Boolean = true
  ): Unit = {
    val in = new FileInputStream(localFile)
    try {
      val out = fs.create(destPath, overwrite)
      try {
        streamCopy(in, out)
      } finally {
        out.close()
      }
    } finally {
      in.close()
    }
  }

  /** The checksum and length of whichever bytes are live at a destination path. */
  final case class PublishedFile(sha256: String, sizeBytes: Long, adopted: Boolean)

  /** Upload unless `destPath` is already published; reports the live bytes' digest and length. */
  def publishIfAbsent(
      localFile: File,
      destPath: Path,
      fs: FileSystem,
      localSha256: String,
      localSizeBytes: Long
  ): PublishedFile = {
    val published =
      if (fs.exists(destPath)) {
        sha256AndSizeOf(destPath, fs).copy(adopted = true)
      } else {
        try {
          // Backstop for an attempt that raced past the check above.
          copyLocalToRemote(localFile, destPath, fs, overwrite = false)
          PublishedFile(localSha256, localSizeBytes, adopted = false)
        } catch {
          case _: FileAlreadyExistsException => sha256AndSizeOf(destPath, fs).copy(adopted = true)
        }
      }
    localFile.delete()
    published
  }

  /** Compute the SHA-256 and length of a remote object without staging it locally. */
  def sha256AndSizeOf(path: Path, fs: FileSystem): PublishedFile = {
    val digest = MessageDigest.getInstance("SHA-256")
    var totalBytes = 0L
    val in = fs.open(path)
    try {
      val buffer = new Array[Byte](BufferSize)
      var bytesRead = in.read(buffer)
      while (bytesRead != -1) {
        digest.update(buffer, 0, bytesRead)
        totalBytes += bytesRead
        bytesRead = in.read(buffer)
      }
    } finally {
      in.close()
    }
    PublishedFile(digest.digest().map("%02x".format(_)).mkString, totalBytes, adopted = false)
  }

  /** Upload a local file to a Hadoop filesystem destination and delete the source. */
  def uploadFile(localFile: File, destPath: Path, fs: FileSystem): Unit = {
    copyLocalToRemote(localFile, destPath, fs)
    localFile.delete()
  }

  /** Compute SHA-256 checksum of a file, returned as a 64-character lowercase hex string. */
  def computeSha256(file: File): String = {
    val digest = MessageDigest.getInstance("SHA-256")
    val fis = new FileInputStream(file)
    try {
      val buffer = new Array[Byte](BufferSize)
      var bytesRead = fis.read(buffer)
      while (bytesRead != -1) {
        digest.update(buffer, 0, bytesRead)
        bytesRead = fis.read(buffer)
      }
    } finally {
      fis.close()
    }
    digest.digest().map("%02x".format(_)).mkString
  }

  /** Unsigned byte-order comparison, matching RocksDB's default comparator. */
  def compareBytes(left: Array[Byte], right: Array[Byte]): Int = {
    val sharedLength = math.min(left.length, right.length)
    var idx = 0
    while (idx < sharedLength) {
      val diff = java.lang.Byte.toUnsignedInt(left(idx)) - java.lang.Byte.toUnsignedInt(right(idx))
      if (diff != 0) return diff
      idx += 1
    }
    left.length - right.length
  }

  private def streamCopy(in: java.io.InputStream, out: java.io.OutputStream): Unit = {
    val buffer = new Array[Byte](BufferSize)
    var bytesRead = in.read(buffer)
    while (bytesRead != -1) {
      out.write(buffer, 0, bytesRead)
      bytesRead = in.read(buffer)
    }
  }
}
