import dlt

@dlt.table(name="silver_business")

def silver_business():
    df = dlt.readStream('silver_fact')\
            .join(dlt.readStream('silver_flights').drop('modified_date'),['flight_id'])\
            .join(dlt.readStream('silver_passenger').drop('modified_date'),['passenger_id'])\
            .join(dlt.readStream('silver_airports').drop('modified_date'),['airport_id'])
    return df


            