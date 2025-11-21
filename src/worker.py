import json
import os
import time
import traceback

from src.influx_migrator import InfluxMigrator
from src.multiprocess_migrator import MultiprocessMigrator
from src.utils import consolidate_checkpoints, generate_time_ranges, setup_logging


class Worker:
    def __init__(self, config: dict):
        self.config = config
        self.logger = setup_logging(config.get("log_level", "INFO"))
        self.num_workers = config.get("num_workers", 4)

    def run_migration(self) -> bool:
        try:
            self.logger.info("=== Start migration from INFLUXDB v1 -> v2 ===")
            main_worker = InfluxMigrator(self.config, logger=self.logger, worker_id="main")

            # Connect to influxDB to get measurements
            # If not measurements, log and return
            if not main_worker.connect_influxdb_v1():
                return False
            measurements = main_worker.get_measurements()
            main_worker.client_v1.close()

            # If not measurements, log and return
            if not measurements:
                self.logger.error("No measurements found to migrate.")
                return False

            # Generate time ranges
            time_ranges = generate_time_ranges(
                self.config["start_time"],
                self.config["end_time"],
                self.config.get("chunk_hours", 24),
            )
            self.logger.info(f"Time range to process: {len(time_ranges)} days chunks")
            checkpoint_dir = f"""checkpoints/{self.config["start_time"]}--{self.config["end_time"]}"""

            # Create complete data to process
            complete_data = {}
            for start_time, end_time in time_ranges:
                complete_data[f"{start_time}--{end_time}"] = measurements

            # If checkpoint exists, resume from there
            data_to_process = {}
            if os.path.exists(f"{checkpoint_dir}/consolidated_checkpoint.json"):
                self.logger.info("Resuming migration from existing consolidated checkpoint.")
                with open(f"{checkpoint_dir}/consolidated_checkpoint.json", "r") as f:
                    consolidate_data = json.load(f)

                    # Compare checkpoint with complete data
                    for k, v in complete_data.items():
                        if k in consolidate_data["range_completed"]:
                            self.logger.info(f"Range {k} already processed. Check measurements.")

                            # Some measurements left to process
                            if len(v) > len(set(consolidate_data["range_completed"][k])):
                                self.logger.info(
                                    f"Range: {k}, Measurements migrated: {len(set(consolidate_data['range_completed'][k]))} then total {len(v)}"
                                )
                                measurement_to_process = list(set(v) - set(consolidate_data["range_completed"][k]))
                                data_to_process[k] = measurement_to_process

                            # All measurements processed
                            else:
                                self.logger.info(f"Range: {k} fully migrated. Skipping.")

                        # New range, process all measurements
                        else:
                            data_to_process[k] = v

                    # All range and all measurements processed
                    if not data_to_process:
                        self.logger.info("All ranges and measurements already migrated. Exiting.")
                        self.logger.info("=== Stop migration from INFLUXDB v1 -> v2 ===")
                        return True

            # No checkpoint, process all data
            else:
                data_to_process = complete_data

            # Instance multiprocess migrator
            migrator = MultiprocessMigrator(
                self.config,
                logger=self.logger,
                checkpoint_dir=checkpoint_dir,
                num_workers=self.num_workers,
            )

            # Migration in parallel
            success = True
            for time_range, measurements in data_to_process.items():
                start_time, end_time = time_range.split("--")
                self.logger.info(f"Processing range: {start_time} to {end_time}")
                success = migrator.run_parallel_migration(start_time, end_time, measurements)

                if not success:
                    self.logger.info(f"Errors in range {start_time} to {end_time}")

                # Sleep between ranges
                time.sleep(self.config.get("range_delay", 1))

        except (Exception, KeyboardInterrupt) as e:
            success = False
            error_msg = f"Fatal migration error: {e}\n{traceback.format_exc()}"
            self.logger.error(error_msg)

        # Consolidate checkpoints
        consolidate_checkpoints(checkpoint_dir, "consolidated_checkpoint.json")
        self.logger.info("=== Stop migration from INFLUXDB v1 -> v2 ===")
        
        return success
