import json
import os
from datetime import datetime
from typing import Any, Dict


class MigrationCheckpoint:
    def __init__(self, worker_id: str, start_time: str, end_time: str, checkpoint_dir: str):
        self.checkpoint_dir = checkpoint_dir
        self._create_checkpoint_directory()
        self.checkpoint_file = f"{self.checkpoint_dir}/{worker_id}_checkpoint.json"
        self.worker_id = worker_id
        self.data = self._load_checkpoint()

    def _create_checkpoint_directory(self):
        try:
            os.makedirs(self.checkpoint_dir, exist_ok=True)
        except Exception as e:
            print(f"Failed to create checkpoint directory: {e}")

    def _load_checkpoint(self) -> Dict[str, Any]:
        """
        Load checkpoint data from the checkpoint file.

        Attempts to read and parse the checkpoint file as JSON. If the file
        doesn't exist or cannot be parsed, returns an empty checkpoint instead.

        Returns:
            Dict[str, Any]: The checkpoint data loaded from file, or an empty
                           checkpoint if the file doesn't exist or is corrupted.
        """
        if os.path.exists(self.checkpoint_file):
            with open(self.checkpoint_file, "r") as f:
                return json.load(f)
        return self._create_empty_checkpoint()

    def _create_empty_checkpoint(self) -> Dict[str, Any]:
        """
        Create an empty checkpoint dictionary with default values.

        Returns:
            Dict[str, Any]: A dictionary containing checkpoint fields initialized with default values:
                - migration_start_time: Timestamp when migration began (None initially)
                - range_completed: List of completed time ranges (empty initially)
                - status: Current migration status ("not_started" initially)
                - errors: List of errors encountered during migration (empty initially)
        """
        return {
            "worker_id": self.worker_id,
            "migration_start_time": None,
            "range_completed": {},
            "errors": [],
        }

    def save(self):
        """
        Save the checkpoint data to a JSON file.

        This method writes the current checkpoint data to the specified checkpoint file
        in JSON format with pretty printing (2-space indentation). All data is serialized
        using the default string conversion for non-JSON-serializable objects.
        """
        with open(self.checkpoint_file, "w") as f:
            json.dump(self.data, f, indent=2, default=str)

    def update_progress(self, time_range: str = None, measurement: str = None):
        if time_range in self.data["range_completed"]:
            self.data["range_completed"][time_range].append(measurement)
        else:
            self.data["range_completed"][time_range] = [measurement]
        self.save()

    def add_error(self, error_msg: str):
        """
        Add an error message to the checkpoint data.

        Creates an error entry with the current timestamp and the provided error message,
        then appends it to the errors list in the checkpoint data and saves the checkpoint.

        Args:
            error_msg (str): The error message to be recorded in the checkpoint.
        """
        error_entry = {"timestamp": datetime.now().isoformat(), "error": error_msg}
        self.data["errors"].append(error_entry)
        self.save()

