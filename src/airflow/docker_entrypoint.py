import os
import subprocess
import sys


def main() -> None:
    if os.environ.get("AIRFLOW_CREATE_METADATA_DB") == "true":
        initializer = "/opt/airflow/project/airflow/init/create_metadata_db.py"
        subprocess.run([sys.executable, initializer], check=True)

    os.execv("/entrypoint", ["/entrypoint", *sys.argv[1:]])


if __name__ == "__main__":
    main()
