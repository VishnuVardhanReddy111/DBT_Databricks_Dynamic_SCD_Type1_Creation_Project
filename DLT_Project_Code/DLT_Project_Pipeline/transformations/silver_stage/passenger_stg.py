import dlt
from pyspark.sql.functions import *
from pyspark.sql.types import *

@dlt.view(name="trans_passenger")

def trans_passenger():
    df = spark.readStream.format('delta').load('/Volumes/datalake/source_raw/bronze/dim_passengers/data/')
    df = df.drop('_rescued_data')
    df = df.withColumn('modified_date',current_timestamp())
    return df


dlt.create_streaming_table(name = "silver_passenger")

dlt.create_auto_cdc_flow(
    target = "silver_passenger",
    source= "trans_passenger",
    sequence_by = col('modified_date'),
    keys=["passenger_id"],
    stored_as_scd_type=1
)