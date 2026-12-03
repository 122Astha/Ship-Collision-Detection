
"""
Data Integration and Large-scale Analysis Exercise 2026/2027
Technische Universitaet Berlin

@author{ywcb00}

Adapted from Robertas Jurkus et al.
https://github.com/RobJur/rnn-vessels-trajectory-prediction
https://doi.org/10.1016/j.engappai.2023.106448
"""

import glob
import numpy as np
from pyproj import Geod
from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import col, desc, lag, least, udf
import pyspark.sql.types as pstypes
import pyspark.pandas as pspd

spark = SparkSession.builder.master("local[*]").config("spark.driver.memory", "4g").getOrCreate()

RESAMPLE_FREQUENCY = '60s'
DISTANCE_THRESHOLD = 100 # meters
LOOKAHEAD_TIME = 5 * 60 # seconds

def loadData() -> pspd.DataFrame:
    # === Data Loading ===
    # Path to the data (folders)
<<<<<<< HEAD
    path = ['/Users/deekshak/Documents/DIA_Project/Ship-Collision-Detection/data/aisdk-2025-01-01-prefiltered.csv']
=======
    path = ['data']
>>>>>>> f3eece5 (process method added)
    print(f'=== Reading AIS data from the following paths: {",".join(path)} ===')
    frames = []
    for p in path:
        # Get data file names
        allFiles = glob.glob(p + "/*.csv")
        for filename in allFiles:
            dfFile = pspd.read_csv(filename, header=0, sep=',', index_col=None)
            frames.append(dfFile)
    # Concatenate all data into one DataFrame
    data = pspd.concat(frames)
    return data

def preprocess(data: pspd.DataFrame) -> pspd.DataFrame:
    # === Data Transformations ===
    RES = int(RESAMPLE_FREQUENCY[:-1]) # seconds
    spark_data = data.to_spark()
    #select interested features and drop incomplete rows and duplicates
    spark_data = (spark_data.select("MMSI", "# Timestamp", "Longitude","Latitude", "SOG", "Heading").dropna().dropDuplicates())
    #parse timestamp;one report per(MMSI,DateTime)
    spark_data = spark_data.selectExpr("*","to_timestamp(`# Timestamp`, 'dd/MM/yyyy HH:mm:ss') AS DateTime")
    #epoch seconds, per vessel and report own minute boundary
    spark_data=spark_data.selectExpr("*","unix_timestamp(DateTime) AS timestamp")
    spark_data=spark_data.selectExpr("*",f"floor(min(timestamp) OVER (PARTITION BY MMSI)/{RES})*{RES} AS g_min",
                                     f"floor(max(timestamp) OVER (PARTITION BY MMSI)/{RES})*{RES} AS g_max",
                                        f"floor(timestamp/{RES})*{RES} AS g_timestamp")
    #generate candidate reports for each vessel and each minute boundary within the vessel's reporting range, and select the nearest report to each minute boundary
    candidate=(spark_data.selectExpr("*",f"explode(sequence(g_timestamp-{RES},g_timestamp+{RES},{RES})) AS grid").where(f"abs(grid-timestamp)<={RES} AND grid>=g_min AND grid<=g_max"))
    candidate=candidate.selectExpr("*","row_number() OVER (PARTITION BY MMSI, grid ORDER BY abs(grid-timestamp), timestamp DESC) AS rn")
    data_s=(candidate.where(col("rn")==1).drop("rn","grid","g_min","g_max","g_timestamp").dropDuplicates(["MMSI", "DateTime"])) #nearest can pick a report twice
    data_s=data_s.selectExpr("*","lead(timestamp) OVER (PARTITION BY MMSI ORDER BY DateTime) AS next_timestamp") #lookahead: valid unitl the next report capped at seconds.
    data_s=data_s.selectExpr("*",f"least({LOOKAHEAD_TIME},coalesce(next_timestamp-timestamp,{LOOKAHEAD_TIME})) AS LookaheadTime").drop("next_timestamp","timestamp")
    return data_s.pandas_api()

def getData() -> pspd.DataFrame: 
    data = loadData()
    data = preprocess(data)
    return data

geod = Geod(ellps='WGS84', proj="utm", zone=33)
def getFuturePosition(lon, lat, azi, dist):
    futLon, futLat, bckAzi = geod.fwd(lon, lat, azi, dist)
    return futLon, futLat

def distanceBetweenCoordinates(thisPos, thatPos):
    azi12, azi21, dist = geod.inv(thisPos[0], thisPos[1], thatPos[0], thatPos[1])
    return dist

# convert knots to meters per second
def ktsToMps(velocityKnots):
    return velocityKnots * 1_852 / (60 * 60)
ktsToMps_udf = udf(ktsToMps, pstypes.DoubleType())

def partitionData(data: pspd.DataFrame):
    spark_data = data.to_spark()
    # five-minute time bucket per report (LOOKAHEAD_TIME is in seconds)
    spark_data = spark_data.selectExpr("*",f"floor(unix_timestamp(DateTime) / {LOOKAHEAD_TIME}) AS partition_id")
    # co-locate every row of a bucket in the same Spark partition
    spark_data = spark_data.repartition("partition_id")

    return spark_data.pandas_api()

def process(partitions) -> pspd.DataFrame:
<<<<<<< HEAD
    raise NotImplementedError # TODO: Student task 2.3
=======
    spark_data = partitions.to_spark()
    # created two aliases for self join.
    vessel_a = spark_data.alias("A")
    vessel_b = spark_data.alias("B")
    # converted timestamps to seconds.
    time_a = col("A.DateTime").cast("long")
    time_b = col("B.DateTime").cast("long")
    # end of each vessel's valid look-ahead interval.
    end_a = time_a + col("A.LookaheadTime")
    end_b = time_b + col("B.LookaheadTime")
    # created candidate pairs:
    # A.MMSI < B.MMSI removes self-pairs and mirrored duplicates.
    # the time conditions require overlapping look-ahead intervals.
    candidates = vessel_a.join(vessel_b, (col("A.MMSI") < col("B.MMSI")) & (time_a <= end_b) & (time_b <= end_a), how="inner")

    # helper function 
    def is_collision(a_lon, a_lat, a_sog, a_heading, a_time, a_lookahead, b_lon, b_lat, b_sog, b_heading, b_time, b_lookahead):
        values = (a_lon, a_lat, a_sog, a_heading, a_time, a_lookahead, b_lon, b_lat, b_sog, b_heading, b_time, b_lookahead)
        if any(value is None for value in values):
            return False
        # Two stationary vessels are not considered a collision.
        if a_sog == 0 and b_sog == 0:
            return False

        # current positions.
        a_position = np.array([a_lon, a_lat])
        b_position = np.array([b_lon, b_lat])

        # Position change after one second.
        a_velocity = np.array(getFuturePosition(a_lon, a_lat, a_heading, ktsToMps(a_sog))) - a_position
        b_velocity = np.array(getFuturePosition(b_lon, b_lat, b_heading, ktsToMps(b_sog))) - b_position

        # shared time interval.
        t0 = max(a_time, b_time)
        t1 = min(a_time + a_lookahead, b_time + b_lookahead)

        if t1 < t0:
            return False

        # positions at the beginning of the shared interval.
        a_at_t0 = a_position + a_velocity * (t0 - a_time)
        b_at_t0 = b_position + b_velocity * (t0 - b_time)

        # Calculate the time when the vessels are closest.
        relative_velocity = a_velocity - b_velocity
        denominator = np.sum(np.power(relative_velocity, 2))

        with np.errstate(divide="ignore", invalid="ignore"):
            minimum_time = -(a_at_t0[0] * a_velocity[0] - a_velocity[0] * b_at_t0[0] - (a_at_t0[0] - b_at_t0[0]) * b_velocity[0] + a_at_t0[1] * a_velocity[1] - a_velocity[1] * b_at_t0[1] - (a_at_t0[1] - b_at_t0[1]) * b_velocity[1]) / denominator

        # handle parallel or stationary relative movement.
        if np.isnan(minimum_time):
            minimum_time = 0
        elif np.isinf(minimum_time):
            minimum_time = t1 - t0

        # keep the minimum time inside the shared interval.
        minimum_time = max(minimum_time, 0)
        minimum_time = min(minimum_time, t1 - t0)

        # calculate the minimum geographic distance.
        minimum_distance = distanceBetweenCoordinates(a_at_t0 + minimum_time * a_velocity, b_at_t0 + minimum_time * b_velocity)
        return bool(minimum_distance < DISTANCE_THRESHOLD)
    
    collision_udf = udf(is_collision, pstypes.BooleanType())
    collisions = candidates.withColumn("collision", collision_udf(col("A.Longitude"), col("A.Latitude"), col("A.SOG"), col("A.Heading"), time_a, col("A.LookaheadTime"), col("B.Longitude"), col("B.Latitude"), col("B.SOG"), col("B.Heading"), time_b, col("B.LookaheadTime"))).where(col("collision"))
    return collisions.select(col("A.MMSI").alias("A.MMSI"), col("A.DateTime").alias("A.DateTime"), col("B.MMSI").alias("B.MMSI"), col("B.DateTime").alias("B.DateTime")).dropDuplicates().pandas_api()
>>>>>>> f3eece5 (process method added)

def main():
    data = getData()
    partitions = partitionData(data)
    collisions = process(partitions)

<<<<<<< HEAD
    collisions = collisions.toPandas()
=======
    collisions = collisions.to_pandas()
>>>>>>> f3eece5 (process method added)
    collisions = collisions.sort_values(["A.MMSI", "A.DateTime", "B.MMSI", "B.DateTime"]).reset_index(drop=True)
    collisions.to_pickle("collisions_spark.pkl")
    try:
        import pandas as pd
        collisionsPandas = pd.read_pickle("collisions_pandas.pkl")
        if(collisions.shape[0] != collisionsPandas.shape[0]):
            print(f'ERROR: Different numbers of collisions: {collisionsPandas.shape[0]} (Pandas) vs. {collisions.shape[0]} (Spark).')
            exit(-2)
        else:
            collisionsDiff = collisions.compare(collisionsPandas)
            if(collisionsDiff.empty):
                print("Spark results and Pandas results are equivalent.")
            else:
                print(f'ERROR: Spark results differ from Pandas results.\n Difference:\n{collisionsDiff}')
                exit(-1)
    except FileNotFoundError:
        print("Could not find Pandas results to compare against.")
        exit(1)

if __name__ == "__main__":
    main()
