import logging
from datetime import datetime
from multiprocessing import Process, Queue
from typing import Any, Dict

from src.checkpoint import MigrationCheckpoint
from src.influx_migrator import InfluxMigrator


class MultiprocessMigrator:
    def __init__(self, config: Dict[str, Any], logger: logging.Logger, checkpoint_dir: str, num_workers: int):
        self.logger = logger
        self.config = config
        self.num_workers = num_workers
        self.checkpoint_dir = checkpoint_dir

    def worker_process(self, worker_id: int, measurement_queue: Queue, start_time: str, end_time: str):
        """
        Worker process function that handles migration of InfluxDB measurements from v1 to v2.

        This function creates a separate InfluxMigrator instance for each worker process,
        establishes connections to both InfluxDB v1 and v2, and processes measurements
        from a shared queue until completion.

        Args:
            worker_id (int): Unique identifier for the worker process
            measurement_queue (Queue): Shared queue containing measurements to migrate
            start_time (str): Start time for the migration time range (ISO format)
            end_time (str): End time for the migration time range (ISO format)

        Returns:
            bool: False if connection establishment fails, otherwise processes until queue is empty
        """
        # Create a separate InfluxMigrator instance for each worker
        checkpoint = MigrationCheckpoint(worker_id, start_time, end_time, self.checkpoint_dir)
        worker_migrator = InfluxMigrator(
            config=self.config, logger=self.logger, worker_id=f"worker_{worker_id}", checkpoint=checkpoint
        )
        worker_migrator.logger.info(f"Worker {worker_id} started")

        # Init checkpoint start time
        if not checkpoint.data["migration_start_time"]:
            checkpoint.data["migration_start_time"] = datetime.now().isoformat()
            checkpoint.save()

        # Connections to InfluxDB v1 and v2
        if not worker_migrator.connect_influxdb_v1():
            return False
        if not worker_migrator.connect_influxdb_v2():
            return False

        # Process measurements from the queue
        while True:
            try:
                measurement = measurement_queue.get(timeout=5)  # Timeout to exit if queue is empty
                # If measurement is None, it's a signal to stop
                if measurement is None:
                    break
                result = worker_migrator.migrate_measurement_range(measurement, start_time, end_time)
                if result is True:
                    worker_migrator.logger.debug(
                        f"Worker {worker_id} migrated measurement: \
                                                      {measurement} for time range {start_time} to {end_time}"
                    )
                else:
                    worker_migrator.logger.error(
                        f"Worker {worker_id} failed to migrate measurement: \
                                                      {measurement} for time range {start_time} to {end_time}"
                    )
            except Exception as e:
                worker_migrator.logger.error(f"Worker {worker_id} error: {e}")

        # Close connections
        worker_migrator.client_v1.close()
        worker_migrator.client_v2.close()

    def run_parallel_migration(self, start_time: str, end_time: str, measurements: list) -> bool:
        """
        Execute a parallel migration process for a given time range and set of measurements.

        This method distributes measurements across multiple worker processes to perform
        migration tasks concurrently. Each worker process will handle a subset of the
        measurements within the specified time range.

        Args:
            start_time (str): The start time for the migration range in string format.
            end_time (str): The end time for the migration range in string format.
            measurements (list): A list of measurements to be processed during migration.

        Returns:
            bool: True if the parallel migration completed successfully, False otherwise.
        """
        self.logger.info(f"Starting parallel migration for range: {start_time} to {end_time}")
        # Create a queue and add measurements
        measurements_queue = Queue()
        for measurement in measurements:
            measurements_queue.put(measurement)

        # Add None signals to stop workers
        for _ in range(self.num_workers):
            measurements_queue.put(None)

        # Create worker processes
        processes = []
        for worker_id in range(self.num_workers):
            p = Process(target=self.worker_process, args=(worker_id, measurements_queue, start_time, end_time))
            processes.append(p)
            p.start()

        # Wait until every process finish
        for process in processes:
            process.join()

        return True
