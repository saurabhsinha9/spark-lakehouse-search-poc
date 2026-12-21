package poc

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object LakehousePoc {
  def main(args: Array[String]): Unit = {
    val base = sys.env.getOrElse("POC_BASE", ".")
    val spark = SparkSession.builder()
      .appName("Nested Parquet Iceberg Search POC")
      .master(sys.env.getOrElse("SPARK_MASTER", "local[2]"))
      .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
      .config("spark.sql.catalog.demo", "org.apache.iceberg.spark.SparkCatalog")
      .config("spark.sql.catalog.demo.type", "hadoop")
      .config("spark.sql.catalog.demo.warehouse", s"$base/warehouse")
      .config("spark.sql.shuffle.partitions", "2")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    try {
      val schema = StructType(Seq(
        StructField("order_id", LongType, false),
        StructField("customer_id", StringType, false),
        StructField("customer_name", StringType, false),
        StructField("city", StringType, false),
        StructField("product", StringType, false),
        StructField("quantity", IntegerType, false),
        StructField("unit_price", DoubleType, false),
        StructField("order_date", DateType, false)
      ))

      val raw = spark.read.option("header", "true").option("dateFormat", "yyyy-MM-dd")
        .schema(schema).csv(s"$base/data/orders.csv")
      // StructType is the schema; struct(...) constructs actual nested struct columns.
      val nested = raw.select(
        col("order_id"), col("order_date"),
        struct(col("customer_id").as("id"), col("customer_name").as("name"),
          col("city")).as("customer"),
        struct(col("product").as("name"), col("quantity").as("quantity"),
          col("unit_price").as("unit_price"),
          round(col("quantity") * col("unit_price"), 2).as("amount")).as("item")
      )
      println("=== Nested schema ===")
      nested.printSchema()
      nested.show(false)
      require(nested.count() == 4, "Expected four input orders")

      // Standalone Parquet files (no transactions or table metadata).
      nested.write.mode("overwrite").parquet(s"$base/out/parquet/orders")
      val parquet = spark.read.parquet(s"$base/out/parquet/orders")
      require(parquet.count() == 4 && parquet.schema.fieldNames.contains("customer") &&
        parquet.schema.fieldNames.contains("item"), "Nested Parquet read-back mismatch")
      println("=== Nested Parquet read-back ===")
      parquet.select("customer.name", "item.amount").show(false)

      // Iceberg is a table abstraction that also uses Parquet data files.
      spark.sql("CREATE NAMESPACE IF NOT EXISTS demo.sales")
      spark.sql("DROP TABLE IF EXISTS demo.sales.orders") // repeatable demo only
      nested.writeTo("demo.sales.orders").using("iceberg").create()
      println("=== Iceberg initial state ===")
      spark.sql("SELECT order_id, customer.city, item.amount FROM demo.sales.orders ORDER BY order_id").show(false)
      val first = spark.sql("SELECT snapshot_id FROM demo.sales.orders.snapshots ORDER BY committed_at DESC LIMIT 1")
        .first().getLong(0)

      val updates = nested.filter("order_id = 1001")
        .withColumn("item", struct(lit("Laptop").as("name"), lit(2).as("quantity"),
          lit(65000.0).as("unit_price"), lit(130000.0).as("amount")))
      updates.createOrReplaceTempView("incoming_updates")
      spark.sql("""MERGE INTO demo.sales.orders t USING incoming_updates s ON t.order_id = s.order_id
        WHEN MATCHED THEN UPDATE SET t.item = s.item
        WHEN NOT MATCHED THEN INSERT *""")
      println("=== Iceberg current after MERGE: 1001 quantity=2 ===")
      spark.sql("SELECT order_id, item.quantity, item.amount FROM demo.sales.orders ORDER BY order_id").show(false)
      println("=== Historical Iceberg snapshot before MERGE ===")
      spark.read.option("snapshot-id", first.toString).format("iceberg")
        .load("demo.sales.orders").filter("order_id = 1001")
        .select("order_id", "item.quantity", "item.amount").show(false)
      spark.sql("SELECT snapshot_id, operation FROM demo.sales.orders.snapshots ORDER BY committed_at").show(false)

      val current = spark.table("demo.sales.orders")
      // Search engines receive simple flattened documents, not Parquet files.
      val searchable = current.select(
        col("order_id").cast("string").as("id"), col("customer.id").as("customer_id"),
        col("customer.name").as("customer_name"), col("customer.city").as("city"),
        col("item.name").as("product"), col("item.quantity").as("quantity"),
        col("item.amount").as("amount"), date_format(col("order_date"), "yyyy-MM-dd").as("order_date")
      )
      searchable.coalesce(1).write.mode("overwrite").json(s"$base/out/search-docs")
      println("=== Search documents ===")
      searchable.orderBy("id").show(false)
      println("Done. Run scripts/index_search.py to publish the JSON to OpenSearch or Solr.")
    } finally spark.stop()
  }
}
