"""
InfluxDB Migration Script - v1 to v2
"""

import argparse
import os
import sys
import shutil
from datetime import datetime
from typing import Any, Dict

# InfluxDB libraries
from influxdb import InfluxDBClient  # For InfluxDB v1
from influxdb_client import InfluxDBClient as InfluxDBClientV2
from src.utils import load_config, validate_time_format
from src.worker import Worker


def test_connections(config: Dict[str, Any]) -> bool:
    """
    Test connections to both InfluxDB v1 and v2 instances.
    This function validates connectivity to configured InfluxDB instances by attempting
    to establish connections, ping the servers, and perform basic operations to verify
    the databases/buckets are accessible
    """
    print("=== TEST CONNECTIONS ===")

    # Test InfluxDB v1
    try:
        v1_config = config["influxdb_v1"]
        client_v1 = InfluxDBClient(
            host=v1_config["host"],
            port=v1_config["port"],
            database=v1_config["database"],
            ssl=v1_config.get("ssl", False),
            verify_ssl=v1_config.get("verify_ssl", False),
            timeout=v1_config.get("timeout", 30),
        )
        version_v1 = client_v1.ping()
        print(f"✅ InfluxDB v1: Connection OK (Version: {version_v1})")

        # Test query
        result = client_v1.query("SHOW MEASUREMENTS LIMIT 5")
        measurements = list(result.get_points())
        print(f"Measurements found: {len(measurements)}")

        client_v1.close()

    except Exception as e:
        print(f"❌ InfluxDB v1: Error - {e}")
        return False

    # Test InfluxDB v2
    try:
        v2_config = config["influxdb_v2"]
        client_v2 = InfluxDBClientV2(
            url=v2_config["url"],
            token=v2_config["token"],
            org=v2_config["org"],
            timeout=v2_config.get("timeout", 30000),
        )
        version_v2 = client_v2.version()
        print(f"✅ InfluxDB v2: Connection OK (Version: {version_v2})")

        # Test bucket
        buckets_api = client_v2.buckets_api()
        bucket = buckets_api.find_bucket_by_name(v2_config["bucket"])
        if bucket:
            print(f'Bucket "{v2_config["bucket"]}": Found')
        else:
            print(f'Bucket "{v2_config["bucket"]}": Not Found')

        client_v2.close()

    except Exception as e:
        print(f"❌ InfluxDB v2: Error - {e}")
        return False

    print("✅ Connection tests completed successfully")
    return True


def parse_arguments():
    """Parse command line arguments for the InfluxDB v1 to v2 Migration Tool."""
    parser = argparse.ArgumentParser(
        description="InfluxDB v1 to v2 Migration Tool",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
            Examples:
            # Test connections only
            python app.py --test-connection
            
            # Migrate specific time range
            python app.py --start_time "2019-08-16T00:00:00Z" --end_time "2019-08-18T00:00:00Z"
            
            # Migrate with custom chunk size
            python app.py --start_time "2019-08-16T00:00:00Z" --end_time "2019-08-20T00:00:00Z" --chunk-hours 12
            
            # Use custom config file
            python app.py --config production.json --start_time "2019-08-16T00:00:00Z" --end_time "2019-08-18T00:00:00Z"
            
            # Reset checkpoint before migration
            python app.py --reset-checkpoint
        """,
    )
    parser.add_argument(
        "--config",
        type=str,
        default="config.json",
        help="Path to the configuration file (default: config.json)",
    )
    parser.add_argument(
        "--start_time",
        type=str,
        help="Migration start time in ISO 8601 format (e.g., 2019-08-16T00:00:00Z)",
    )
    parser.add_argument(
        "--end_time",
        type=str,
        help="Migration end time in ISO 8601 format (e.g., 2019-08-16T00:00:00Z)",
    )
    parser.add_argument(
        "--chunk-hours",
        type=int,
        default=24,
        help="Time chunk size in hours (default: 24)",
    )
    parser.add_argument(
        "--test-connection",
        action="store_true",
        help="Test connections to InfluxDB v1 and v2 and exit",
    )
    parser.add_argument(
        "--reset-checkpoint",
        action="store_true",
        help="Reset the migration checkpoint and exit",
    )
    return parser.parse_args()


def main():
    """
    Main entry point for the data migration application.

    This function orchestrates the complete migration workflow including:
    - Parsing and validating command line arguments
    - Validating time format and range constraints
    - Loading and validating configuration files
    - Handling special operations (connection testing, checkpoint reset)
    - Executing the data migration process

    The function supports several modes of operation:
    - Normal migration mode: Migrates data between specified time ranges
    - Test connection mode: Validates database/service connections
    - Reset checkpoint mode: Removes existing migration checkpoints

    Time validation ensures:
    - Start and end times are in valid ISO format (YYYY-MM-DDTHH:MM:SSZ)
    - Start time is before end time

    Exits with code 0 on success, 1 on failure or user interruption.

    Raises:
        KeyboardInterrupt: When user stops the process with Ctrl+C
        Exception: For any unexpected errors during execution
        SystemExit: With appropriate exit codes based on operation result
    """
    try:
        # Parse command line arguments
        args = parse_arguments()

        # Load configuration file
        try:
            config = load_config(args.config)
        except Exception as e:
            print(f"❌ Error loading config: {e}")
            sys.exit(1)

        # Test connections
        if args.test_connection:
            success = test_connections(config)
            sys.exit(0 if success else 1)

        if not args.start_time or not args.end_time:
            if args.reset_checkpoint:
                print("❌ Start time and end time are required for migration.")
                sys.exit(1)

        # Validate time formats
        if not validate_time_format(args.start_time):
            print(f"❌ Invalid start time format: {args.start_time}")
            print("Please use ISO format like: 2025-08-20T00:00:00Z")
            sys.exit(1)

        if not validate_time_format(args.end_time):
            print(f"❌ Invalid end time format: {args.end_time}")
            print("Please use ISO format like: 2025-08-22T00:00:00Z")
            sys.exit(1)

        # Validate start < end
        start_dt = datetime.fromisoformat(args.start_time.replace("Z", "+00:00"))
        end_dt = datetime.fromisoformat(args.end_time.replace("Z", "+00:00"))

        if start_dt >= end_dt:
            print("❌ Start time must be before end time")
            print(f"Start: {args.start_time}")
            print(f"End: {args.end_time}")
            sys.exit(1)

        # Override migration config with command line arguments
        config["start_time"] = args.start_time
        config["end_time"] = args.end_time
        config["chunk_hours"] = args.chunk_hours

        # Reset checkpoint
        if args.reset_checkpoint:
            checkpoint_dir = f"""checkpoints/{config["start_time"]}--{config["end_time"]}"""
            if os.path.exists(checkpoint_dir):
                shutil.rmtree(checkpoint_dir)
                print(f"Checkpoint {checkpoint_dir} removed")
            else:
                print("No checkpoint to remove")
            sys.exit(0)

        # Instance migrator object and run
        migrator = Worker(config)
        success = migrator.run_migration()
        sys.exit(0 if success else 1)

    except KeyError:
        print("Migration process stopped by user")
        sys.exit(1)
    # except Exception as e:
    #     print(f"Fatal error: {e}")
    #     sys.exit(1)


if __name__ == "__main__":
    main()
