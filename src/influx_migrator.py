import logging
import time
from datetime import datetime
from typing import Any, Dict, List

# InfluxDB Libraries
from influxdb import InfluxDBClient  # InfluxDB v1
from influxdb_client import InfluxDBClient as InfluxDBClientV2
from influxdb_client import Point
from influxdb_client.client.write_api import SYNCHRONOUS

# Local modules
from src.checkpoint import MigrationCheckpoint


class InfluxMigrator:
    def __init__(
        self, config: Dict[str, Any], logger: logging.Logger, worker_id: str, checkpoint: MigrationCheckpoint = None
    ):
        self.config = config
        self.logger = logger
        self.checkpoint = checkpoint
        self.worker_id = worker_id

        # Client InfluxDB v1
        self.client_v1 = None
        self.client_v2 = None
        self.write_api = None

    def connect_influxdb_v1(self) -> bool:
        """
        Establish a connection to InfluxDB v1 database.

        Reads configuration from self.config["influxdb_v1"] and creates an InfluxDBClient
        instance with the specified connection parameters. Tests the connection by
        performing a ping operation.

        Returns:
            bool: True if connection is successfully established, False otherwise.

        Raises:
            Exception: Any exception during connection establishment is caught and logged.
        """
        try:
            v1_config = self.config["influxdb_v1"]
            self.client_v1 = InfluxDBClient(
                host=v1_config["host"],
                port=v1_config["port"],
                database=v1_config["database"],
                ssl=v1_config.get("ssl", False),
                verify_ssl=v1_config.get("verify_ssl", False),
                timeout=v1_config.get("timeout", 30),
            )
            # Connection test
            self.client_v1.ping()
            self.logger.info(f"{self.worker_id} | Connection INFLUXDB v1 established")
            return True
        except Exception as e:
            self.logger.error(f"{self.worker_id} | Error connecting to InfluxDB v1: {e}")
            return False

    def connect_influxdb_v2(self) -> bool:
        """
        Establishes a connection to InfluxDB v2 and initializes the write API.

        This method reads the InfluxDB v2 configuration from the config dictionary,
        creates a client connection, tests the connection with a ping, and sets up
        the write API for synchronous operations.

        Returns:
            bool: True if connection is successful, False otherwise.

        Raises:
            Exception: Any exception during connection setup is caught and logged.
        """
        try:
            v2_config = self.config["influxdb_v2"]
            self.client_v2 = InfluxDBClientV2(
                url=v2_config["url"],
                token=v2_config["token"],
                org=v2_config["org"],
                timeout=v2_config.get("timeout", 30000),  # Default in ms
            )
            # Connection test
            self.client_v2.ping()
            self.write_api = self.client_v2.write_api(write_options=SYNCHRONOUS)
            self.logger.info(f"{self.worker_id} | Connection INFLUXDB v2 established")
            return True
        except Exception as e:
            self.logger.error(f"{self.worker_id} | Error connecting to InfluxDB v2: {e}")
            return False

    def get_measurements(self) -> List[str]:
        """
        Retrieve all measurement names from InfluxDB v1 database.
        
        Executes a 'SHOW MEASUREMENTS' query against the InfluxDB v1 client to fetch
        all available measurement names in the database. The results are sorted 
        alphabetically for consistent ordering.
        
        Returns:
            List[str]: A sorted list of measurement names. Returns an empty list
                      if an error occurs during the query execution.
        
        Raises:
            Exception: Logs any exceptions that occur during the query execution
                      but does not re-raise them, returning an empty list instead.
        """
        try:
            # Get all measurements from InfluxDB v1
            result = self.client_v1.query("SHOW MEASUREMENTS")
            measurements = sorted([point["name"] for point in result.get_points()])
            self.logger.info(f"Measurements to migrate: {len(measurements)}")
            return measurements

        except Exception as e:
            self.logger.error(f"Error getting measurements: {e}")
            return []

    def query_v1_data(self, measurement: str, start_time: str, end_time: str) -> List[Dict]:
        """
        Query data from InfluxDB v1 for a specific measurement within a time range.
        
        Args:
            measurement (str): The name of the measurement to query from
            start_time (str): The start time for the query range (inclusive)
            end_time (str): The end time for the query range (exclusive)
        
        Returns:
            List[Dict]: A list of dictionaries containing the queried data points
        """
        try:
            query = f"""
            SELECT * FROM "{measurement}" 
            WHERE time >= '{start_time}' AND time < '{end_time}'
            """
            # result = self.client_v1.query(query, chunked=True, chunk_size=self.config.get("query_chunk_size", 10000))
            result = self.client_v1.query(query)
            points = list(result.get_points())

            self.logger.debug(f"{self.worker_id} | Query v1 completed: {len(points)} points for {measurement}")
            return points

        except Exception as e:
            self.logger.error(f"{self.worker_id} | Error querying v1 for {measurement}: {e}")
            raise

    def convert_to_v2_points(self, v1_points: List[Dict], measurement: str) -> List[Point]:
        """
        Convert InfluxDB v1 points to InfluxDB v2 Point objects.
        
        This method transforms a list of v1 data points (dictionaries) into v2 Point objects,
        handling timestamp conversion, and categorizing fields as either tags or fields based
        on configuration and data type.
        
        Args:
            v1_points (List[Dict]): List of v1 data points as dictionaries containing
                                   time, tags, and field data.
            measurement (str): The measurement name for the InfluxDB v2 points.
        
        Returns:
            List[Point]: List of InfluxDB v2 Point objects ready for writing to the database.
        """
        v2_points = []
        # Loop around v1 points
        for point in v1_points:
            try:
                # Create point v2
                p = Point(measurement)

                # Add timestamp
                if "time" in point:
                    timestamp = datetime.fromisoformat(point["time"].replace("Z", "+00:00"))
                    p.time(timestamp)
                # Add tags and fields
                for key, value in point.items():
                    if key == "time":
                        continue
                    # Determine if it's a tag or a field based on the configuration
                    tag_keys = self.config.get("tag_keys", {}).get(measurement, [])
                    if key in tag_keys or isinstance(value, str):
                        p.tag(key, str(value))
                    else:
                        p.field(key, value)
                v2_points.append(p)
            except Exception as e:
                self.logger.error(f"{self.worker_id} | Error converting point: {e}")
                continue
        return v2_points

    def write_to_v2(self, points: List[Point], bucket: str) -> bool:
        """
        Write a list of data points to InfluxDB v2 with batching and retry logic.
        
        This method processes points in configurable batches, implements exponential
        backoff retry strategy for failed writes, and includes delays between batches
        to avoid overwhelming the database.
        
        Args:
            points (List[Point]): List of InfluxDB Point objects to write to the database.
            bucket (str): Name of the InfluxDB bucket where data will be written.
        
        Returns:
            bool: True if all points were successfully written, False if an error occurred.
        
        Configuration:
            - write_batch_size: Number of points to write per batch (default: 5000)
            - max_retries: Maximum number of retry attempts per batch (default: 3)
            - batch_delay: Sleep time in seconds between batches (default: 0.1)
        """
        try:
            # If there are no points, return True
            if not points:
                return True

            # Get batch size, or default to 5000
            batch_size = self.config.get("write_batch_size", 5000)

            for i in range(0, len(points), batch_size):
                batch = points[i : i + batch_size]

                # Retry and backoff
                retry_count = 0
                max_retries = self.config.get("max_retries", 3)

                while retry_count < max_retries:
                    try:
                        self.write_api.write(bucket=bucket, record=batch)
                        break
                    except Exception as e:
                        retry_count += 1
                        if retry_count >= max_retries:
                            raise e
                        wait_time = 2**retry_count
                        self.logger.warning(
                            f"{self.worker_id} | Error writing, retry {retry_count}/{max_retries} in {wait_time}s: {e}"
                        )
                        time.sleep(wait_time)

                # Sleep between batches
                time.sleep(self.config.get("batch_delay", 0.1))

            return True

        except Exception as e:
            self.logger.error(f"Error writing v2: {e}")
            return False

    def migrate_measurement_range(self, measurement: str, start_time: str, end_time: str) -> bool:
        """
        Migrate data for a specific measurement within a given time range from InfluxDB v1 to v2.
        
        This method queries data from InfluxDB v1, converts it to v2 format, and writes it to
        the v2 database. Progress is tracked using checkpoints, and errors are logged.
        
        Args:
            measurement (str): The name of the measurement to migrate
            start_time (str): Start time for the data range to migrate
            end_time (str): End time for the data range to migrate
            
        Returns:
            bool: True if migration was successful or no data was found, False if an error occurred
        """
        try:
            time_range = f"{start_time}--{end_time}"
            self.logger.info(f"{self.worker_id} | Migrating {measurement} from {start_time} to {end_time}")

            # Query data on Influx V1
            v1_points = self.query_v1_data(measurement, start_time, end_time)

            if not v1_points:
                self.logger.info(f"{self.worker_id} | No data found for {measurement} in the range")
                # Update checkpoint
                self.checkpoint.update_progress(time_range, measurement)
                return True

            # Convert to v2 format
            v2_points = self.convert_to_v2_points(v1_points, measurement)

            # Write to v2
            bucket = self.config["influxdb_v2"]["bucket"]
            success = self.write_to_v2(v2_points, bucket)

            if success:
                # Update checkpoint
                self.checkpoint.update_progress(time_range, measurement)
                self.logger.info(f"{self.worker_id} | Migrated {len(v1_points)} points for {measurement}")
                return True
            else:
                self.checkpoint.add_error(f"{self.worker_id} | Error writing {measurement} {time_range}")
                return False

        except Exception as e:
            error_msg = f"{self.worker_id} | Error migrating {measurement} {time_range}: {e}"
            self.logger.error(error_msg)
            self.checkpoint.add_error(error_msg)
            return False
