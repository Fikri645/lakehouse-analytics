"""Shared SparkSession builder, configured for the Iceberg REST catalog
backed by MinIO (path-style S3). Self-contained so each job can be
``spark-submit``-ed inside the container without package-import gymnastics.
"""
from __future__ import annotations


def build_spark(app: str):
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.appName(app)
        .config("spark.sql.catalog.rest",
                "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.rest.type", "rest")
        .config("spark.sql.catalog.rest.uri", "http://rest:8181")
        .config("spark.sql.catalog.rest.io-impl",
                "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.rest.warehouse", "s3://warehouse/")
        .config("spark.sql.catalog.rest.s3.endpoint", "http://minio:9000")
        .config("spark.sql.catalog.rest.s3.path-style-access", "true")
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions."
                "IcebergSparkSessionExtensions")
        .config("spark.sql.defaultCatalog", "rest")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark
