import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

from src.config import HOURLY_VARIABLES, PROCESSED_DIR, RAW_DIR

logger = logging.getLogger(__name__)

def create_spark(app_name: str='weather-etl') -> SparkSession:
    '''Start a local Spark session that uses all CPU cores.'''
    return (
        SparkSession.builder.appName(app_name)
        .master('local[*]')
        .config('spark.sql.session.timeZone', 'Africa/Casablanca')
        .config('spark.sql.shuffle.partitions', '8')
        .getOrCreate()
    )


def read_raw(spark: SparkSession, raw_dir=RAW_DIR) -> DataFrame:
    '''Read every raw JSON file. multiLine is needed because each file is one Big JSON object'''
    return spark.read.option('multiLine', True).json(str(raw_dir / '*.json'))


def explode_hourly(raw: DataFrame) -> DataFrame:
    """Turn parallel arrays (time, temperature, ...) into one row per city per hour."""
    columns = ['time'] + HOURLY_VARIABLES
    arrays = raw.select('city', *[F.col(f"hourly.{c}").alias(c) for c in columns])
    # array_zip glues the arrays together element by element, explode makes one row per element
    zipped = arrays.select('city', F.explode(F.arrays_zip(*columns)).alias('row'))
    return zipped.select(
        'city',
        F.to_timestamp(F.col('row.time'), "yyyy-MM-dd'T'HH:mm").alias('observed_at'),
        *[F.col(f'row.{c}').cast(DoubleType()).alias(c) for c in HOURLY_VARIABLES],
    )