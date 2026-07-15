import dlt
from pyspark.sql.functions import *
from pyspark.sql.types import *

@dlt.view(name="trans_airports")

def trans_airports():
    df = spark.readStream.format('delta').load('/Volumes/datalake/source_raw/bronze/dim_airports/data/')
    df = df.drop('_rescued_data')\
        .withColumn('modified_date',current_timestamp())
    return df


dlt.create_streaming_table(name="silver_airports")

dlt.create_auto_cdc_flow(
    target="silver_airports",
    source="trans_airports",
    keys=['airport_id'],
    sequence_by=col('modified_date'),
    stored_as_scd_type=1
)