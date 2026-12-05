# MySQL master data

This directory contains the MySQL schema and idempotent loader for the shared
route, terminal, bus, and schedule configuration in `src/data/routes/`.

The root Docker Compose setup applies the schema and runs the master-data
loader after MySQL becomes healthy. The route JSON files are included in the
repository so a clean Compose startup can seed the same reference records.

The current project configuration models five terminals, not intermediate
passenger stops. These tables therefore describe terminal-level master data;
they do not imply that intermediate-stop schedules or stop-arrival events
already exist.

## 1. Prepare local connection settings

The repository's `src/.env.example` documents local database settings. Keep any
real credentials in an untracked `.env`, never in a committed file. The loader
does not parse `.env` itself; the MySQL environment variables must be present
in the PowerShell process that runs it, as shown in step 3.

## 2. Create the database and tables

Create the configured database if it does not exist, then apply the schema:

```powershell
Get-Content -Raw src\storage\mysql\schema.sql |
  mysql --host=127.0.0.1 --user=<your-user> --password <your-database>
```

The schema creates `terminals`, `routes`, `buses`, `schedules`, and
`schedule_config`. Foreign keys prevent schedules from referring to a bus on
the wrong route or to unknown terminals.

## 3. Validate and load the JSON configuration

Install the loader's dependency in your active Python environment:

```powershell
python -m pip install -r src\storage\mysql\requirements.txt
```

Validate the project JSON files without connecting to MySQL:

```powershell
python src\storage\mysql\load_master_data.py --check
```

Expected summary:

```text
Validated master data: 4 routes, 5 terminals, 20 buses, 20 schedules.
```

Set the connection values in the current PowerShell session, then load the
records. These are process-local environment variables; replace the example
values with the account you configured in MySQL:

```powershell
$env:MYSQL_HOST = "127.0.0.1"
$env:MYSQL_PORT = "3306"
$env:MYSQL_USER = "<your-user>"
$env:MYSQL_PASSWORD = "<your-password>"
$env:MYSQL_DATABASE = "<your-database>"
python src\storage\mysql\load_master_data.py
```

The load is transactional and can be run again to update rows from the JSON
source. It validates references and counts before writing. It does not create
the database or manage user accounts.

Verify the loaded record counts:

```sql
SELECT
    (SELECT COUNT(*) FROM routes) AS routes,
    (SELECT COUNT(*) FROM terminals) AS terminals,
    (SELECT COUNT(*) FROM buses) AS buses,
    (SELECT COUNT(*) FROM schedules) AS schedules;
```

`read_master_data(connection)` reads terminals, routes, and buses from MySQL
as dictionaries in the shape accepted by the PostgreSQL warehouse loader.
Pass it an open MySQL Connector connection; it closes its cursor but leaves
the connection lifecycle to the caller.
