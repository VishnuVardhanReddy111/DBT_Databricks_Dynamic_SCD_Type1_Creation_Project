import dlt
from pyspark.sql.functions import *
from pyspark.sql.types import *
@dlt.view(name="trans_flight")

def trans_flight():
    df = spark.readStream.format('delta').load('/Volumes/datalake/source_raw/bronze/dim_flights/data/')
    df = df.withColumn('flight_date',to_date(col('flight_date')))\
        .drop('_rescued_data')\
        .withColumn('modified_date',current_timestamp())
    return df


dlt.create_streaming_table("silver_flights")

dlt.create_auto_cdc_flow(
  target = "silver_flights",
  source = "trans_flight",
  sequence_by=col("modified_date"),
  keys = ["flight_id"],
  stored_as_scd_type = 1
)
