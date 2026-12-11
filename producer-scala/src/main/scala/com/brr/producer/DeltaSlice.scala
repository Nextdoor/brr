package com.brr.producer

case class DeltaSlice(partitionValues: Map[String, String]) extends Serializable
