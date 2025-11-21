import json
import logging
import os
import sys
from datetime import datetime, timedelta
from typing import Any, Dict, List, Tuple


def setup_logging(log_level: str = "INFO") -> logging.Logger:
    """
    Set up and configure a logger for the influx migration application.
    Creates a logger with console output formatting that includes timestamp,
    logger name, log level, and message. The logger outputs to stdout with
    a standardized format.
    Args:
        log_level (str, optional): The logging level to set. Must be a valid
            logging level name (DEBUG, INFO, WARNING, ERROR, CRITICAL).
            Defaults to "INFO".
    Returns:
        logging.Logger: Configured logger instance named 'influx_migration'
            with console handler attached.
    """
    # Formatter configuration
    formatter = logging.Formatter("%(asctime)s - %(name)s - %(levelname)s - %(message)s", datefmt="%Y-%m-%d %H:%M:%S")

    # Main logger
    logger = logging.getLogger("influx_migration")
    logger.setLevel(getattr(logging, log_level.upper()))

    # Console handler
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setFormatter(formatter)
    console_handler.setLevel(getattr(logging, log_level.upper()))

    # Add handler to logger
    logger.addHandler(console_handler)

    return logger


def validate_time_format(time_str: str) -> bool:
    """
    Validate time format is ISO 8601
    """
    try:
        datetime.fromisoformat(time_str.replace("Z", "+00:00"))
        return True
    except ValueError:
        return False


def load_config(config_file: str = "config.json") -> Dict[str, Any]:
    """
    Load configuration data from a JSON file.

    Args:
        logging (logging.Logger): Logger instance for error reporting.
        config_file (str, optional): Path to the configuration file. Defaults to "config.json".

    Returns:
        Dict[str, Any]: Dictionary containing the parsed configuration data.

    Raises:
        SystemExit: If the configuration file is not found or contains invalid JSON.
            The function logs the specific error before exiting.
    """
    try:
        with open(config_file, "r") as f:
            return json.load(f)
    except FileNotFoundError:
        print(f"Configuration file {config_file} not found")
        sys.exit(1)
    except json.JSONDecodeError as e:
        print(f"Error parsing configuration: {e}")
        sys.exit(1)


def generate_time_ranges(start_time: str, end_time: str, chunk_hours: int = 24) -> List[Tuple[str, str]]:
    """
    Generate time ranges by splitting a time period into chunks of specified duration.
    
    Takes a start and end time in ISO format and divides the period into smaller 
    time ranges of the specified chunk size in hours.
    
    Args:
        start_time (str): Start time in ISO format (e.g., "2023-01-01T00:00:00Z")
        end_time (str): End time in ISO format (e.g., "2023-01-02T00:00:00Z")
        chunk_hours (int, optional): Size of each time chunk in hours. Defaults to 24.
    
    Returns:
        List[Tuple[str, str]]: List of tuples containing start and end times for each chunk
                              in ISO format with 'Z' suffix. Returns empty list on error.
    """
    try:
        start_dt = datetime.fromisoformat(start_time.replace("Z", "+00:00"))
        end_dt = datetime.fromisoformat(end_time.replace("Z", "+00:00"))

        ranges = []
        current_start = start_dt

        while current_start < end_dt:
            current_end = min(current_start + timedelta(hours=chunk_hours), end_dt)
            ranges.append((current_start.strftime("%Y-%m-%dT%H:%M:%SZ"), current_end.strftime("%Y-%m-%dT%H:%M:%SZ")))
            current_start = current_end

        return ranges

    except Exception as e:
        print(f"Error generating time ranges: {e}")
        return []


def consolidate_checkpoints(checkpoints_dir: str, output_file: str) -> bool:
    """
    Consolidates multiple checkpoint JSON files into a single consolidated checkpoint file.
    
    This function reads all JSON checkpoint files from the specified directory (excluding
    the output file itself), merges their 'range_completed' data by summing values for
    matching keys, and writes the consolidated result to a new file.
    
    Args:
        checkpoints_dir (str): Path to the directory containing checkpoint files
        output_file (str): Name of the output consolidated checkpoint file
        
    Returns:
        bool: True if consolidation was successful
    """
    # Remove consolidated checkpoint if exists to recreate it
    consolidated_path = os.path.join(checkpoints_dir, output_file)
    if os.path.exists(consolidated_path):
        os.remove(consolidated_path)

    # Get all checkpoint files
    checkpoint_files = [
        os.path.join(checkpoints_dir, f)
        for f in os.listdir(checkpoints_dir)
        if f.endswith(".json") and f != output_file
    ]

    # Consolidate checkpoints
    consolidated_range_completed = {}
    for checkpoint_file in checkpoint_files:
        with open(checkpoint_file, "r") as f:
            checkpoint_data = json.load(f)
            for k, v in checkpoint_data["range_completed"].items():
                if k not in consolidated_range_completed:
                    consolidated_range_completed[k] = v
                else:
                    consolidated_range_completed[k] += v
    consolidated_data = {"worker": "main_process", "range_completed": consolidated_range_completed}

    # Write consolidated checkpoint
    with open(consolidated_path, "w") as f:
        json.dump(consolidated_data, f, indent=2)

    return True
