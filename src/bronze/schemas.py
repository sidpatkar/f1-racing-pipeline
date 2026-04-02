from pyspark.sql.types import (
    StructType, StructField, IntegerType, StringType,
    FloatType, DoubleType, DateType
)

CIRCUITS = StructType([
    StructField("circuitId", IntegerType()),
    StructField("circuitRef", StringType()),
    StructField("name", StringType()),
    StructField("location", StringType()),
    StructField("country", StringType()),
    StructField("lat", DoubleType()),
    StructField("lng", DoubleType()),
    StructField("alt", IntegerType()),
    StructField("url", StringType()),
])

CONSTRUCTORS = StructType([
    StructField("constructorId", IntegerType()),
    StructField("constructorRef", StringType()),
    StructField("name", StringType()),
    StructField("nationality", StringType()),
    StructField("url", StringType()),
])

DRIVERS = StructType([
    StructField("driverId", IntegerType()),
    StructField("driverRef", StringType()),
    StructField("number", IntegerType()),
    StructField("code", StringType()),
    StructField("forename", StringType()),
    StructField("surname", StringType()),
    StructField("dob", DateType()),
    StructField("nationality", StringType()),
    StructField("url", StringType()),
])

RACES = StructType([
    StructField("raceId", IntegerType()),
    StructField("year", IntegerType()),
    StructField("round", IntegerType()),
    StructField("circuitId", IntegerType()),
    StructField("name", StringType()),
    StructField("date", DateType()),
    StructField("time", StringType()),
    StructField("url", StringType()),
    StructField("fp1_date", StringType()),
    StructField("fp1_time", StringType()),
    StructField("fp2_date", StringType()),
    StructField("fp2_time", StringType()),
    StructField("fp3_date", StringType()),
    StructField("fp3_time", StringType()),
    StructField("quali_date", StringType()),
    StructField("quali_time", StringType()),
    StructField("sprint_date", StringType()),
    StructField("sprint_time", StringType()),
])

RESULTS = StructType([
    StructField("resultId", IntegerType()),
    StructField("raceId", IntegerType()),
    StructField("driverId", IntegerType()),
    StructField("constructorId", IntegerType()),
    StructField("number", IntegerType()),
    StructField("grid", IntegerType()),
    StructField("position", IntegerType()),
    StructField("positionText", StringType()),
    StructField("positionOrder", IntegerType()),
    StructField("points", FloatType()),
    StructField("laps", IntegerType()),
    StructField("time", StringType()),
    StructField("milliseconds", IntegerType()),
    StructField("fastestLap", IntegerType()),
    StructField("rank", IntegerType()),
    StructField("fastestLapTime", StringType()),
    StructField("fastestLapSpeed", StringType()),
    StructField("statusId", IntegerType()),
])

QUALIFYING = StructType([
    StructField("qualifyId", IntegerType()),
    StructField("raceId", IntegerType()),
    StructField("driverId", IntegerType()),
    StructField("constructorId", IntegerType()),
    StructField("number", IntegerType()),
    StructField("position", IntegerType()),
    StructField("q1", StringType()),
    StructField("q2", StringType()),
    StructField("q3", StringType()),
])

PIT_STOPS = StructType([
    StructField("raceId", IntegerType()),
    StructField("driverId", IntegerType()),
    StructField("stop", IntegerType()),
    StructField("lap", IntegerType()),
    StructField("time", StringType()),
    StructField("duration", StringType()),
    StructField("milliseconds", IntegerType()),
])

LAP_TIMES = StructType([
    StructField("raceId", IntegerType()),
    StructField("driverId", IntegerType()),
    StructField("lap", IntegerType()),
    StructField("position", IntegerType()),
    StructField("time", StringType()),
    StructField("milliseconds", IntegerType()),
])

DRIVER_STANDINGS = StructType([
    StructField("driverStandingsId", IntegerType()),
    StructField("raceId", IntegerType()),
    StructField("driverId", IntegerType()),
    StructField("points", FloatType()),
    StructField("position", IntegerType()),
    StructField("positionText", StringType()),
    StructField("wins", IntegerType()),
])

CONSTRUCTOR_STANDINGS = StructType([
    StructField("constructorStandingsId", IntegerType()),
    StructField("raceId", IntegerType()),
    StructField("constructorId", IntegerType()),
    StructField("points", FloatType()),
    StructField("position", IntegerType()),
    StructField("positionText", StringType()),
    StructField("wins", IntegerType()),
])

CONSTRUCTOR_RESULTS = StructType([
    StructField("constructorResultsId", IntegerType()),
    StructField("raceId", IntegerType()),
    StructField("constructorId", IntegerType()),
    StructField("points", FloatType()),
    StructField("status", StringType()),
])

STATUS = StructType([
    StructField("statusId", IntegerType()),
    StructField("status", StringType()),
])

SEASONS = StructType([
    StructField("year", IntegerType()),
    StructField("url", StringType()),
])

ALL_TABLES = {
    "circuits":              ("circuits.csv",              CIRCUITS),
    "constructors":          ("constructors.csv",          CONSTRUCTORS),
    "drivers":               ("drivers.csv",               DRIVERS),
    "races":                 ("races.csv",                 RACES),
    "results":               ("results.csv",               RESULTS),
    "qualifying":            ("qualifying.csv",            QUALIFYING),
    "pit_stops":             ("pit_stops.csv",             PIT_STOPS),
    "lap_times":             ("lap_times.csv",             LAP_TIMES),
    "driver_standings":      ("driver_standings.csv",      DRIVER_STANDINGS),
    "constructor_standings": ("constructor_standings.csv", CONSTRUCTOR_STANDINGS),
    "constructor_results":   ("constructor_results.csv",   CONSTRUCTOR_RESULTS),
    "status":                ("status.csv",                STATUS),
    "seasons":               ("seasons.csv",               SEASONS),
}
