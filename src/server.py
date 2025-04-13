import grpc
from concurrent import futures
import station_pb2
import station_pb2_grpc
import os
import re
from cassandra.cluster import Cluster
from cassandra.query import SimpleStatement, ConsistencyLevel
import cassandra
from pyspark.sql import SparkSession
from datetime import datetime


class StationService(station_pb2_grpc.StationServicer):
    def __init__(self):
        # TODO: create schema for weather data; 
        # TODO: load station data from ghcnd-stations.txt; 

        prefix = os.environ.get('PROJECT', 'p6')
        contact_points = [f"{prefix}-db-1", f"{prefix}-db-2", f"{prefix}-db-3"]
        
        self.cluster = Cluster(contact_points=contact_points)
        self.cass = self.cluster.connect()
        
        self.cass.execute("DROP KEYSPACE IF EXISTS weather")
        self.cass.execute("""
            CREATE KEYSPACE weather 
            WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}
        """)
        
        self.cass.execute("""
            CREATE TYPE weather.station_record (
                tmin int,
                tmax int
            )
        """)

        self.cass.execute("""
            CREATE TABLE weather.stations (
                id text,
                date date,
                name text static,
                record frozen<station_record>,
                PRIMARY KEY (id, date)
            ) WITH CLUSTERING ORDER BY (date ASC)
        """)

        self.spark = SparkSession.builder.appName("p6").getOrCreate()

        self.load_station_data()

        self.prepare_statements()
        # ============ Server Stated Successfully =============
        print("Server started")  # Don't delete this line!

    def prepare_statements(self):
        self.insert_temp_stmt = self.cass.prepare("""
            INSERT INTO weather.stations (id, date, record)
            VALUES (?, ?, {tmin: ?, tmax: ?})
        """)
        self.insert_temp_stmt.consistency_level = ConsistencyLevel.ONE

        self.max_temp_stmt = self.cass.prepare("""
            SELECT MAX(record.tmax) AS max_tmax
            FROM weather.stations
            WHERE id = ?
        """)
        self.max_temp_stmt.consistency_level = ConsistencyLevel.THREE

        self.station_name_stmt = self.cass.prepare("""
            SELECT name
            FROM weather.stations
            WHERE id = ?
            LIMIT 1
        """)

    def load_station_data(self):
        lines_rdd = self.spark.sparkContext.textFile("ghcnd-stations.txt")

        parsed_rdd = lines_rdd.map(lambda line: {
            'id': line[0:11].strip(),
            'state': line[38:40].strip(),
            'name': line[41:71].strip()
        })

        wi_stations = parsed_rdd.filter(lambda station: station['state'] == 'WI').collect()

        for station in wi_stations:
            self.cass.execute(
                """
                INSERT INTO weather.stations (id, name) 
                VALUES (%s, %s)
                """,
                (station['id'], station['name'])
            )

    def StationSchema(self, request, context):
        try:
            rows = self.cass.execute("DESCRIBE TABLE weather.stations")
            schema = rows.one().create_statement
            return station_pb2.StationSchemaReply(schema=schema, error="")
        except Exception as e:
            return station_pb2.StationSchemaReply(schema="", error=str(e))

    def StationName(self, request, context):
        try:
            station_id = request.station
            rows = self.cass.execute(self.station_name_stmt, [station_id])
            station_name = rows.one().name if rows.one() else ""
            return station_pb2.StationNameReply(name=station_name, error="")
        except Exception as e:
            return station_pb2.StationNameReply(name="", error=str(e))

    def RecordTemps(self, request, context):
        try:
            date_obj = datetime.strptime(request.date, '%Y-%m-%d').date()

            self.cass.execute(
                self.insert_temp_stmt,
                [request.station, date_obj, request.tmin, request.tmax]
            )
            return station_pb2.RecordTempsReply(error="")
        except (cassandra.Unavailable, cassandra.cluster.NoHostAvailable) as e:
            return station_pb2.RecordTempsReply(error="unavailable")
        except Exception as e:
            return station_pb2.RecordTempsReply(error=str(e))

    def StationMax(self, request, context):
        try:
            rows = self.cass.execute(self.max_temp_stmt, [request.station])
            max_tmax = rows.one().max_tmax if rows.one() else -1
            return station_pb2.StationMaxReply(tmax=max_tmax, error="")
        except (cassandra.Unavailable, cassandra.cluster.NoHostAvailable) as e:
            return station_pb2.StationMaxReply(tmax=-1, error="unavailable")
        except Exception as e:
            return station_pb2.StationMaxReply(tmax=-1, error=str(e))


def serve():
    server = grpc.server(
        futures.ThreadPoolExecutor(max_workers=9),
        options=[("grpc.so_reuseport", 0)],
    )
    station_pb2_grpc.add_StationServicer_to_server(StationService(), server)
    server.add_insecure_port('0.0.0.0:5440')
    server.start()
    server.wait_for_termination()


if __name__ == '__main__':
    serve()
