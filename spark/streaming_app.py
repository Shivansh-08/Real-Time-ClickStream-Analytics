# spark/streaming_app.py
import os
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StringType, DoubleType
from pyspark.sql.functions import from_json, col, window, to_timestamp, countDistinct, to_json, struct
import pandas as pd
from sqlalchemy import create_engine
import urllib.parse
import traceback

# --- Postgres config (from env, with defaults) --------------------------------
PG_HOST = os.environ.get("POSTGRES_HOST", "localhost")
PG_PORT = os.environ.get("POSTGRES_PORT", "5432")
PG_DB = os.environ.get("POSTGRES_DB", "clickstream")
PG_USER = os.environ.get("POSTGRES_USER", "postgres")
PG_PASS = os.environ.get("POSTGRES_PASSWORD", "postgres")

# --- Kafka config (from env, with defaults) ----------------------------------
KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "clicks")

# --- HDFS config (from env, with defaults) ------------------------------------
HDFS_NAMENODE = os.environ.get("HDFS_NAMENODE", "hdfs://namenode:9000")
HDFS_ARCHIVE_PATH = os.environ.get("HDFS_ARCHIVE_PATH", "/clickstream/raw_events")

# --- Windows/Hadoop native helpers & local dirs --------------------------------
HADOOP_CANDIDATE = Path("C:/hadoop")
HADOOP_BIN = HADOOP_CANDIDATE / "bin"
if (HADOOP_BIN / "winutils.exe").exists():
    os.environ.setdefault("HADOOP_HOME", str(HADOOP_CANDIDATE))
    os.environ["PATH"] = str(HADOOP_BIN) + os.pathsep + os.environ.get("PATH", "")
    os.environ.setdefault("JAVA_TOOL_OPTIONS", f"-Djava.library.path={str(HADOOP_BIN)}")

DEFAULT_BASE = Path("C:/spark_runtime")
DEFAULT_BASE.mkdir(parents=True, exist_ok=True)

SPARK_LOCAL_DIRS = os.environ.get("SPARK_LOCAL_DIRS", str(DEFAULT_BASE / "local"))
CHECKPOINT_BASE = os.environ.get("SPARK_CHECKPOINT_DIR", str(DEFAULT_BASE / "checkpoints"))

Path(SPARK_LOCAL_DIRS).mkdir(parents=True, exist_ok=True)
Path(CHECKPOINT_BASE).mkdir(parents=True, exist_ok=True)

# --- Postgres engine helper ---------------------------------------------------
def pg_engine():
    pw = urllib.parse.quote_plus(PG_PASS)
    url = f"postgresql://{PG_USER}:{pw}@{PG_HOST}:{PG_PORT}/{PG_DB}"
    # create_engine with default options; SQLAlchemy will handle connections
    return create_engine(url, connect_args={})

def write_df_to_pg(df_pandas: pd.DataFrame, table_name: str):
    """Write pandas DataFrame to Postgres table (append). Safe no-op for empty frames."""
    if df_pandas is None or df_pandas.empty:
        return
    try:
        eng = pg_engine()
        # use to_sql (psycopg2 driver expected). index=False to avoid extra column.
        df_pandas.to_sql(table_name, eng, if_exists="append", index=False)
    except Exception:
        # print full traceback to console so Spark driver log shows it
        print(f"[ERROR] writing to table {table_name}:")
        traceback.print_exc()
    finally:
        try:
            eng.dispose()
        except Exception:
            pass

# --- foreachBatch handlers (ensure output columns EXACTLY match SQL create_tables.sql) ---
def foreach_batch_active_users(df, epoch_id):
    try:
        agg = df.groupBy(window(col("ts"), "1 minute", "1 minute")) \
                .agg(countDistinct("user_id").alias("active_users"))

        pdf = agg.select(
            col("window.start").cast("string").alias("window_start"),
            col("window.end").cast("string").alias("window_end"),
            col("active_users").cast("int").alias("active_users")
        ).toPandas()

        if not pdf.empty:
            # Convert timestamp columns to proper datetime64[ns] format
            pdf["window_start"] = pd.to_datetime(pdf["window_start"])
            pdf["window_end"] = pd.to_datetime(pdf["window_end"])
            # ensure order and types: (window_start, window_end, active_users)
            pdf = pdf[["window_start", "window_end", "active_users"]]
            write_df_to_pg(pdf, "active_users")
    except Exception:
        print("[ERROR] foreach_batch_active_users failed:")
        traceback.print_exc()

def foreach_batch_top_products(df, epoch_id):
    try:
        prod = df.filter(col("product_id").isNotNull()) \
                 .groupBy(window(col("ts"), "5 minutes", "1 minute"), col("product_id")) \
                 .count() \
                 .withColumnRenamed("count", "views")

        pdf = prod.select(
            col("window.start").cast("string").alias("window_start"),
            col("window.end").cast("string").alias("window_end"),
            col("product_id"),
            col("views").cast("int").alias("views")
        ).toPandas()

        if not pdf.empty:
            # Convert timestamp columns to proper datetime64[ns] format
            pdf["window_start"] = pd.to_datetime(pdf["window_start"])
            pdf["window_end"] = pd.to_datetime(pdf["window_end"])
            pdf = pdf[["window_start", "window_end", "product_id", "views"]]
            write_df_to_pg(pdf, "top_products")
    except Exception:
        print("[ERROR] foreach_batch_top_products failed:")
        traceback.print_exc()

def foreach_batch_conversion(df, epoch_id):
    try:
        funnel = df.groupBy(window(col("ts"), "10 minutes", "1 minute"), col("event_type")) \
                   .count()

        pdf = funnel.select(
            col("window.start").cast("string").alias("window_start"),
            col("window.end").cast("string").alias("window_end"),
            col("event_type"),
            col("count").cast("int").alias("count")
        ).toPandas()

        if pdf.empty:
            return

        # Convert timestamp columns to proper datetime64[ns] format
        pdf["window_start"] = pd.to_datetime(pdf["window_start"])
        pdf["window_end"] = pd.to_datetime(pdf["window_end"])

        pivot = pdf.pivot_table(index=["window_start", "window_end"],
                                columns="event_type",
                                values="count",
                                fill_value=0).reset_index()

        # ensure expected columns exist and have defaults
        for name in ["page_view", "add_to_cart", "purchase", "search"]:
            if name not in pivot.columns:
                pivot[name] = 0

        pivot["conversion_rate"] = pivot.apply(
            lambda r: (r.get("purchase", 0) / r.get("page_view", 0)) if r.get("page_view", 0) else 0.0,
            axis=1
        )

        out_cols = ["window_start", "window_end", "conversion_rate", "page_view", "add_to_cart", "purchase", "search"]
        pivot = pivot[out_cols]

        write_df_to_pg(pivot, "conversion_rates")
    except Exception:
        print("[ERROR] foreach_batch_conversion failed:")
        traceback.print_exc()

# --- main: build Spark and start streams --------------------------------------
def main():
    # Ensure JAVA_HOME is set correctly (in case default-jdk installed a different version)
    import subprocess
    if not os.environ.get("JAVA_HOME") or not os.path.exists(os.environ.get("JAVA_HOME", "")):
        try:
            java_path = subprocess.check_output(["readlink", "-f", "/usr/bin/java"], text=True).strip()
            java_home = java_path.replace("/bin/java", "")
            os.environ["JAVA_HOME"] = java_home
            os.environ["PATH"] = f"{java_home}/bin:{os.environ.get('PATH', '')}"
        except Exception:
            pass  # Use existing JAVA_HOME if detection fails
    
    # Set up PYTHONPATH for PySpark if SPARK_HOME is available
    spark_home = os.environ.get("SPARK_HOME")
    if spark_home:
        import glob
        py4j_path = glob.glob(f"{spark_home}/python/lib/py4j-*.zip")
        if py4j_path:
            pythonpath = f"{spark_home}/python:{py4j_path[0]}"
            if "PYTHONPATH" in os.environ:
                os.environ["PYTHONPATH"] = f"{pythonpath}:{os.environ['PYTHONPATH']}"
            else:
                os.environ["PYTHONPATH"] = pythonpath
    
    # Configure Spark to use Kafka connector
    # Add JVM options to work around Java 17+ DirectByteBuffer issue with Spark 3.3.2
    jvm_options = "--add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED"
    
    # Spark automatically loads JARs from SPARK_HOME/jars directory
    # If JARs are in the jars directory, no need to specify them explicitly
    # Otherwise, use packages to download dependencies
    if spark_home and os.path.exists(f"{spark_home}/jars/spark-sql-kafka-0-10_2.12-3.3.2.jar"):
        # JARs are in the jars directory - Spark will auto-load them
        spark_config = SparkSession.builder \
            .appName("clickstream-streaming") \
            .config("spark.sql.shuffle.partitions", "2") \
            .config("spark.local.dir", SPARK_LOCAL_DIRS) \
            .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true") \
            .config("spark.sql.adaptive.enabled", "true") \
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
            .config("spark.driver.extraJavaOptions", jvm_options) \
            .config("spark.executor.extraJavaOptions", jvm_options)
    else:
        # Fallback: use packages to automatically download all dependencies
        spark_config = SparkSession.builder \
            .appName("clickstream-streaming") \
            .config("spark.sql.shuffle.partitions", "2") \
            .config("spark.local.dir", SPARK_LOCAL_DIRS) \
            .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true") \
            .config("spark.sql.adaptive.enabled", "true") \
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
            .config("spark.driver.extraJavaOptions", jvm_options) \
            .config("spark.executor.extraJavaOptions", jvm_options) \
            .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.2")
    
    spark = spark_config.getOrCreate()

    # informational prints (driver logs)
    print("SPARK_LOCAL_DIRS:", SPARK_LOCAL_DIRS)
    print("CHECKPOINT_BASE:", CHECKPOINT_BASE)
    print("HADOOP_HOME:", os.environ.get("HADOOP_HOME"))
    print("JAVA_TOOL_OPTIONS:", os.environ.get("JAVA_TOOL_OPTIONS"))
    print("KAFKA_BOOTSTRAP_SERVERS:", KAFKA_BOOTSTRAP_SERVERS)
    print("KAFKA_TOPIC:", KAFKA_TOPIC)
    print("HDFS_NAMENODE:", HDFS_NAMENODE)
    print("HDFS_ARCHIVE_PATH:", HDFS_ARCHIVE_PATH)

    schema = StructType() \
        .add("user_id", StringType()) \
        .add("session_id", StringType()) \
        .add("event_type", StringType()) \
        .add("page", StringType()) \
        .add("product_id", StringType()) \
        .add("price", DoubleType()) \
        .add("timestamp", StringType())

    # Read from Kafka
    raw = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", KAFKA_TOPIC) \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .load()

    # Parse JSON from Kafka value
    parsed = raw.select(
        from_json(col("value").cast("string"), schema).alias("json"),
        col("timestamp").alias("kafka_timestamp")
    ).selectExpr(
        "json.user_id as user_id",
        "json.session_id as session_id",
        "json.event_type as event_type",
        "json.page as page",
        "json.product_id as product_id",
        "json.price as price",
        "json.timestamp as timestamp",
        "kafka_timestamp"
    ).withColumn("ts", to_timestamp("timestamp"))

    # Archive raw events to HDFS (write as JSON)
    # Note: HDFS path should be accessible; if HDFS is not available, this will fail
    # For local testing, you can use file:///path/to/local/dir instead
    try:
        archive_path = f"{HDFS_NAMENODE}{HDFS_ARCHIVE_PATH}"
        print(f"[spark] Setting up HDFS archive to: {archive_path}")
        
        # Write raw events as JSON to HDFS
        query_archive = parsed.select(
            to_json(struct(
                col("user_id"),
                col("session_id"),
                col("event_type"),
                col("page"),
                col("product_id"),
                col("price"),
                col("timestamp"),
                col("ts")
            )).alias("value")
        ).writeStream \
            .format("json") \
            .option("path", archive_path) \
            .option("checkpointLocation", str(Path(CHECKPOINT_BASE) / "hdfs_archive")) \
            .outputMode("append") \
            .trigger(processingTime="30 seconds") \
            .start()
        print(f"[spark] HDFS archive stream started")
    except Exception as e:
        print(f"[spark] WARNING: HDFS archive setup failed (continuing without it): {e}")
        query_archive = None

    # console sink (for quick debugging)
    query_console = parsed.writeStream \
                         .format("console") \
                         .option("truncate", False) \
                         .option("checkpointLocation", str(Path(CHECKPOINT_BASE) / "console")) \
                         .start()

    # foreachBatch streams (each has own checkpoint dir)
    q1 = parsed.writeStream.foreachBatch(lambda df, eid: foreach_batch_active_users(df, eid)) \
               .outputMode("update") \
               .option("checkpointLocation", str(Path(CHECKPOINT_BASE) / "active_users")) \
               .start()

    q2 = parsed.writeStream.foreachBatch(lambda df, eid: foreach_batch_top_products(df, eid)) \
               .outputMode("update") \
               .option("checkpointLocation", str(Path(CHECKPOINT_BASE) / "top_products")) \
               .start()

    q3 = parsed.writeStream.foreachBatch(lambda df, eid: foreach_batch_conversion(df, eid)) \
               .outputMode("update") \
               .option("checkpointLocation", str(Path(CHECKPOINT_BASE) / "conversion_rates")) \
               .start()

    print("[spark] Streams started. Press Ctrl+C to stop.")
    try:
        query_console.awaitTermination()
    except KeyboardInterrupt:
        print("[spark] Stopping streams...")
        q1.stop(); q2.stop(); q3.stop(); query_console.stop()
        if query_archive:
            query_archive.stop()
        spark.stop()

if __name__ == "__main__":
    main()
