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
    'precipitation': (0.0, 500.0),
    'wind_speed_10m': (0.0, 200.0),
    'surface_pressure': (800.0, 1100.0),
    'cloud_cover': (0.0, 100.0)
}

COLUMN_NAMES = {
    'temperature_2m': 'temperature_c',
    'relative_humidity_2m': 'humidity_pct',
    'precipitation': 'precipitation_mm',
    'wind_speed_10m': 'wind_speed_kmh',
    'surface_pressure': 'pressure_hpa',
    'cloud_cover': 'cloud_cover_pct'
}

def clean(df: DataFrame) -> DataFrame:
    '''Null out impossible values, drop unusable rows, remove duplicates.'''
    for column, (low, high) in VALID_RANGES.items():
        df = df.withColumn(column, F.when(F.col(column).between(low, high), F.col(column)))
    return df.dropna(subset=['city', 'observed_at', 'temperature_2m']).dropDuplicates(['city', 'observed_at'])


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
        .withColumn('is_rainy', F.col('precipitation_mm') > 0)
        .withColumn('temp_category',
            F.when(F.col('temperature_c') < 10, 'cold')
            .when(F.col('temperature_c') < 25, 'mild')
            .when(F.col('temperature_c') < 30, 'warm')
            .otherwise('hot'),
        )
    )

def aggregate_daily(df: DataFrame) -> DataFrame:
    '''One row per city per day with summary statistics.'''
    return (
        df.groupBy('city', 'date')
        .agg(
            F.round(F.avg('temperature_c'), 2).alias('avg_temp_c'),
            F.round(F.min('temperature_c'), 2).alias('min_temp_c'),
            F.round(F.max('temperature_c'), 2).alias('max_temp_c'),
            F.round(F.sum('precipitation_mm'), 2).alias('total_precipitation_mm'),
            F.round(F.avg('humidity_pct'), 2).alias('avg_humidity_pct'),
            F.round(F.max('wind_speed_kmh'), 2).alias('max_wind_speed_kmh'),
            F.round(F.avg('pressure_hpa'), 2).alias('avg_pressure_hpa'),
            F.round(F.avg('cloud_cover_pct'), 2).alias('avg_cloud_cover_pct'),
            F.sum(F.col('is_rainy').cast('int')).alias('rainy_hours'),
            F.count('*').alias('hours_recorded'),
        )
        .orderBy('city', 'date')
    )


def write_parquet(df: DataFrame, path, partition_by: str | None = None) -> None:
    '''Write a DataFrame as Parquet, replacing previous output.'''
    writer = df.write.mode('overwrite')
    if partition_by:
        writer = writer.partitionBy(partition_by)
    writer.parquet(str(path))


def main() -> None:
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    spark = create_spark()
    spark.sparkContext.setLogLevel('WARN')

    exploded = explode_hourly(read_raw(spark))
    hourly = add_derived_columns(rename_columns(clean(exploded))).cache()
    daily = aggregate_daily(hourly)

    logger.info('Rows before cleaning: %d', exploded.count())
    logger.info('Hourly rows after cleaning: %d', hourly.count())

    write_parquet(hourly, PROCESSED_DIR / 'hourly', partition_by='city')
    write_parquet(daily, PROCESSED_DIR / 'daily')
    logger.info('Daily rows: %d', daily.count())
    logger.info('Written to %s', PROCESSED_DIR)

    spark.stop()


if __name__ == '__main__':
    main()