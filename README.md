# PowerBIActivityLog

A Python script that loads Power BI report views to SQL Server, so you can see who opens which report.

`activity_log.py` reads the Power BI activity log (`ViewReport` events) and writes one row per view into a SQL Server table. Run it every hour from Task Scheduler, cron or Airflow and you get a history that you can join with your own user and report data. Each run continues from the last loaded hour, so a missed run is filled by the next one, and a re-run does not create duplicates.

Why not use the Power BI usage metrics report: it covers one workspace at a time and keeps only 30 days. The activity log API covers the whole tenant, and in your own table the history is kept as long as you want.

## How it works

1. Get an access token with `msal`: service principal (client credentials) or username and password of a Fabric administrator.
2. Read `MAX(ActivityTime)` from the table. The window starts at that hour minus `ACTIVITY_LOG_RELOAD_HOURS` (default 2) and ends at the end of the last full hour in UTC. Empty table: the last full hour plus the reload hours.
3. `GET /admin/activityevents` with `$filter=Activity eq 'ViewReport'`, one request per UTC day of the window.
4. Follow `continuationUri` until the last page. One hour often comes in several pages, and some pages are empty.
5. Keep `UserId`, `WorkSpaceName`, `ArtifactName`, `CreationTime`. Some events have no workspace or report name, these columns are `NULL` then.
6. In one transaction: `DELETE` the rows of the window, then `INSERT` the new rows with parameters. If anything fails, the table stays as it was.

Example: the last row is at 09:58 and the script runs at 11:05. It loads 07:00 to 11:00 and replaces these four hours in the table.

Auth and HTTP code is in `pbi_client.py`. It is a copy of the file from [PowerBI_refresh](https://github.com/frezj/PowerBI_refresh): token cache, timeout, retries on `429` and `5xx`, paging. Keep it next to `activity_log.py`.

## Setup

Python 3.8 or newer and the Microsoft ODBC driver for SQL Server (17 or 18).

```bash
pip install -r requirements.txt
```

Create the target table:

```sql
CREATE TABLE py.activity_log (
    UserId        nvarchar(256) NULL,
    WorkSpaceName nvarchar(256) NULL,
    ArtifactName  nvarchar(256) NULL,
    ActivityTime  datetime2(0)  NOT NULL  -- UTC
);
```

The script inserts into these four columns by name, so the table can have more columns with defaults, for example a load timestamp. Each run deletes and inserts by `ActivityTime`, so an index helps on a big table:

```sql
CREATE CLUSTERED INDEX ix_activity_log_time ON py.activity_log (ActivityTime);
```

Keep only this script's rows in the table. Rows in the reload window are deleted, whatever their source.

Copy `.env.example` to `.env` next to the script and fill it in, or set the same variables in the environment. `.env` is in `.gitignore`, do not commit it.

| Variable | Required | Description |
|---|---|---|
| `PBI_TENANT_ID` | yes | Entra ID tenant id (GUID) or domain, e.g. `contoso.onmicrosoft.com` |
| `PBI_CLIENT_ID` | for service principal | Application (client) id. Optional for the password flow |
| `PBI_CLIENT_SECRET` | for service principal | Client secret. If set, user name and password are ignored |
| `PBI_USERNAME` | for password flow | Fabric administrator account |
| `PBI_PASSWORD` | for password flow | Password of this account |
| `ACTIVITY_LOG_ODBC` | yes | ODBC connection string, e.g. `DRIVER={ODBC Driver 17 for SQL Server};SERVER=...;DATABASE=DWH;UID=...;PWD=...` or `Trusted_Connection=yes` instead of `UID`/`PWD` |
| `ACTIVITY_LOG_TABLE` | no | Target table, default `py.activity_log`. Format `table`, `schema.table` or `[db].[schema].[table]` |
| `ACTIVITY_LOG_RELOAD_HOURS` | no | How many hours before the last loaded hour to load again, default `2`. `0` loads from the last loaded hour |

Environment variables win over values in `.env`. `python-dotenv` is optional.

### Service principal (recommended)

The activity log is an admin API. A user needs the Fabric administrator role, and the username and password flow does not work with MFA. A service principal needs neither.

1. In Entra ID, register an app and create a client secret. Do not add any Power BI API permissions to the app. With admin-consent permissions on the app the admin APIs return an error.
2. Create a security group and add the app to it.
3. In the Fabric admin portal, Tenant settings, Admin API settings, enable *Service principals can access read-only admin APIs* for this group.
4. Set `PBI_TENANT_ID`, `PBI_CLIENT_ID`, `PBI_CLIENT_SECRET`.

The service principal does not need access to any workspace. The client secret has an expiry date, set a reminder to renew it.

### Username and password (fallback)

Set `PBI_USERNAME` and `PBI_PASSWORD` of a Fabric administrator and leave `PBI_CLIENT_SECRET` empty. The account must not have MFA.

## Run

```bash
python activity_log.py
```

Example output:

```
41 ViewReport events from 2026-11-30 07:00 to 2026-11-30 11:00 UTC
   anna@example.com Sales Daily sales 2026-11-30 07:15:02
   ...
Deleted 38 old rows, inserted 41 rows into py.activity_log
```

To reload a range, for example after a failed day, pass UTC dates or hours. `--to` is not included and defaults to the end of the last full hour:

```bash
python activity_log.py --from 2026-11-28 --to 2026-11-29
python activity_log.py --from 2026-11-30T06
```

On Windows you can double-click the file. The window stays open until you press Enter. When the script runs without a console (Task Scheduler, cron, Airflow) it does not wait.

| Exit code | Meaning |
|---|---|
| 0 | Done, also when the window had no events |
| 1 | API, token or database error. The table was not changed |
| 2 | Config error, e.g. a missing variable, a bad `--from` date or `--from` not before `--to` |

## Gotchas

- **Late events.** Most events show up in the log within 30 minutes, but Microsoft says the lag can be up to 60 minutes. That is why each run loads the last hours again. With the default of 2 hours and an hourly run, an hour is loaded three times, so a late event has about 2 hours to appear. If you run the script less often, the window grows by itself, because it starts from the last loaded row.
- **Quiet hours.** The start is the last row in the table, not the last run. After a night with no views the morning run loads the whole night again. This costs one or two extra requests, the result is the same.
- **History.** The API returns only the last 28 days. The script never starts earlier, even with `--from`, so rows older than 28 days are not deleted. To fill older data you need another source.
- **Times are UTC.** `ActivityTime` is UTC, convert it in your reports.
- **Hour 23:00.** The API accepts a range only inside one UTC day. The script asks for 23:00:00.000 to 23:59:59.999, so the last hour of the day works.
- **Limit.** The API allows 200 requests per hour for the tenant. An hourly run takes a few requests, a reload of 28 days takes 28 and more (one per day plus pages). This is a problem only if other tools also call it.
- **Fractions of a second** are dropped from `CreationTime`. `datetime2(0)` would round `09:59:59.6` up to `10:00:00`, into the next hour.
- **ODBC Driver 18** encrypts the connection by default. If the server has a self-signed certificate, add `TrustServerCertificate=yes` to the connection string, or better install a trusted certificate.
- **MFA.** The username and password flow fails with `AADSTS50076` or `AADSTS50079` when MFA is required. Use a service principal.

## Tests

The tests do not call Power BI or SQL Server. HTTP is mocked with [responses](https://github.com/getsentry/responses), the database connection is a fake, and `pyodbc` is not imported.

```bash
pip install -r requirements-dev.txt
ruff check .
pytest
```

What is covered: config and table name check, the reload window (last loaded hour, empty table, `--from`/`--to`, 28 days limit), split by UTC day (incl. 23:00 and time zones), paging with empty pages, parsing of `CreationTime`, delete and insert in one transaction with rollback, two runs giving the same rows, exit codes.

GitHub Actions runs the same checks on pushes to `main` and on pull requests.

## Links

- [Admin - Get Activity Events](https://learn.microsoft.com/en-us/rest/api/power-bi/admin/get-activity-events)
- [Track user activities in Power BI](https://learn.microsoft.com/en-us/fabric/enterprise/powerbi/service-admin-auditing)
- [Service principal for read-only admin APIs](https://learn.microsoft.com/en-us/fabric/admin/metadata-scanning-enable-read-only-apis)
