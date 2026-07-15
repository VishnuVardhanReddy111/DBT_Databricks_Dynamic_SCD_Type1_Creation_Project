import dlt
from pyspark.sql.functions import *
from pyspark.sql.types import *
rules = {
    "rule_1":"booking_id IS NOT NULL",
    "rule_2":"passenger_id IS NOT NULL"
}

@dlt.table(name="fact_stg")

def fact_stg():
    df = spark.readStream.format('delta').load('/Volumes/datalake/source_raw/bronze/fact_bookings/data')
    return df

@dlt.view(name="trans_bookings")

def trans_bookings():
    df = spark.readStream.table('fact_stg')
    df = df.withColumn('amount',col('amount').cast('double'))\
        .withColumn('booking_date',to_date(col('booking_date'),'yyyy-MM-dd'))\
        .drop("_rescued_data")\
        .withColumn('modified_date',current_timestamp())
    return df

@dlt.table(name="silver_fact")
@dlt.expect_all_or_drop(rules)
def silver_fact():
    df = spark.readStream.table('trans_bookings')
    return df