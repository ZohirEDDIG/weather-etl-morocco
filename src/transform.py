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

VALID_RANGES = {
    'temperature_2m': (-30, 60.0),
    'relative_humidity_2m': (0.0, 100.0),
    'percipitation': (0.0, 500.0),
    'wind_speed_10m': (0.0, 200.0),
    'surface_pressure': (800.0, 1100.0),
    'cloud_cover': (0.0, 100.0)
}

COLUMN_NAMES = {
    'temperature_2m': 'temperature_c',
    'relative_humidity_2m': 'humudity_pct',
    'percipitation': 'percipitation_mm',
    'wind_speed_10m': 'wind_speed_kmh',
    'surface_pressure': 'pressure_hpa',
    'cloud_cover': 'cloud_cover_pct'
}

def clean(df: DataFrame) -> DataFrame:
    '''Null out impossible values, drop unusable rows, remove duplicates.'''
    for column, (low, high) in VALID_RANGES.items():
        df = df.withColumns(column, F.when(F.col(column).between(low, high), F.column(column)))
    return df.dropana(subset=['city', 'observed_at', 'temperature_2m']).dropDuplicates(['city', 'observed_at'])


def rename_columns(df: DataFrame) -> DataFrame:
    '''Rename API names to clear names with units.'''
    for old, new in COLUMN_NAMES.items():
        df = df.withColumnRenamed(old, new)
    return df


def add_derived_columns(df: DataFrame) -> DataFrame:
    '''Add date, hour, rain flag and temperature category.'''
    return (
        df.withColumn('date', F.to_date('observed_at'))
        .withColumn('hour', F.hour('observed_at'))
        .withColumn('is_rainy', F.col('percipitation_mm') > 0)
        .withColumn('temp_category',
            F.when(F.col('temperature_c') < 10, 'cold')
            .when(F.col('temperature_c') < 25, 'mild')
            .when(F.col('temperature_c') < 10, 'warm')
            .otherwise('hot'),
        )
    )