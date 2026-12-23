from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType

RAW_LOG_SCHEMA = StructType(
    [
        StructField("request_id", StringType()),
        StructField("event_time", StringType()),
        StructField("ingest_time", StringType()),
        StructField("user_id", StringType()),
        StructField("session_id", StringType()),
        StructField("article_id", StringType()),
        StructField("action", StringType()),
        StructField("channel", StringType()),
        StructField("device", StringType()),
        StructField("province", StringType()),
        StructField("status", IntegerType()),
        StructField("latency_ms", LongType()),
        StructField("bytes", LongType()),
        StructField("referrer", StringType()),
        StructField("user_agent", StringType()),
    ]
)

CORRUPT_RECORD_COLUMN = "_corrupt_record"
RAW_LOG_WITH_CORRUPT_SCHEMA = StructType(
    [*RAW_LOG_SCHEMA.fields, StructField(CORRUPT_RECORD_COLUMN, StringType())]
)

ARTICLE_DIM_SCHEMA = StructType(
    [
        StructField("article_id", StringType(), False),
        StructField("title", StringType(), False),
        StructField("category", StringType(), False),
        StructField("author_id", StringType(), False),
        StructField("publish_time", StringType(), False),
        StructField("content_length", IntegerType(), False),
    ]
)

ACTIONS = ("view", "like", "share", "comment")
CHANNELS = ("organic_search", "social", "direct", "push", "referral")
DEVICES = ("android", "ios", "mobile_web", "desktop")
