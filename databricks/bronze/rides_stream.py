from pyspark import pipelines as dp
import pyspark.sql.functions as F
EH_NAMESPACE = spark.conf.get("eventhubs.namespace")
EH_NAME = spark.conf.get("eventhubs.name")
EH_CONN_STR = spark.conf.get("eventhubs.connectionString")
EH_CONSUMER_GROUP = spark.conf.get("eventhubs.consumerGroup", "$Default")
KAFKA_BOOTSTRAP = f"{EH_NAMESPACE}:9093"
KAFKA_JAAS = (
    "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required "
    f'username="$ConnectionString" password="{EH_CONN_STR}";'
)
@dp.table(
    name="uber_lakehouse.bronze.rides_stream",
    comment="Continuous ingestion of live ride events from Azure Event Hub via Kafka API.",
    table_properties={
        "quality": "bronze",
        "layer": "bronze",
        "source_format": "eventhubs_kafka",
        "source_owner": "doha_eventhub",
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    },
)
def rides_stream():
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", EH_NAME)
        .option("kafka.security.protocol", "SASL_SSL")
        .option("kafka.sasl.mechanism", "PLAIN")
        .option("kafka.sasl.jaas.config", KAFKA_JAAS)
        .option("kafka.group.id", EH_CONSUMER_GROUP)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )
    df = (
        raw.withColumn("body_str", F.col("value").cast("string"))
           .withColumn("event_partition", F.col("partition"))
           .withColumn("event_offset", F.col("offset"))
           .withColumn("event_kafka_topic", F.col("topic"))
           .withColumn("event_timestamp", F.col("timestamp"))
           .withColumn("_ingested_at", F.current_timestamp())
           .withColumn("_source_system", F.lit("azure_event_hub_kafka"))
    )
    return df