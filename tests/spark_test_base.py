"""Shared local SparkSession helper for unit tests."""

from __future__ import annotations

import os
import sys
import unittest

from pyspark.sql import SparkSession


class SparkTestCase(unittest.TestCase):
    """Base TestCase providing a shared local PySpark session across test classes."""

    spark: SparkSession

    @classmethod
    def setUpClass(cls) -> None:
        super().setUpClass()
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
        os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("pei-ecommerce-unit-tests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.default.parallelism", "2")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")
