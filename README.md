# PowerBIActivityLog

A Python script that loads Power BI report views to SQL Server, so you can see who opens which report.

`activity_log.py` reads the Power BI activity log (`ViewReport` events) for the last full hour and inserts one row per view into a SQL Server table. Run it every hour from Task Scheduler, cron or Airflow and you get a history that you can join with your own user and report data.

Why not use the Power BI usage metrics report: it covers one workspace at a time and keeps only 30 days. The activity log API covers the whole tenant, and in your own table the history is kept as long as you want.

## How it works

1. Get an access token with `msal`: service principal (client credentials) or username and password of a Fabric administrator.
2. `GET /admin/activityevents` for the last full hour in UTC with `$filter=Activity eq 'ViewReport'`.
3. Follow `continuationUri` until the last page. One hour often comes in several pages, and some pages are empty.
4. Keep `UserId`, `WorkSpaceName`, `ArtifactName`, `CreationTime`. Some events have no workspace or report name, these columns are `NULL` then.
5. Insert all rows with one parameterized `INSERT` in one transaction. If the insert fails, nothing is written.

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

The script inserts into these four columns by name, so the table can have more columns with defaults, for example a load timestamp.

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
3 ViewReport events from 2026-11-30 09:00 to 10:00 UTC
   anna@example.com Sales Daily sales 2026-11-30 09:15:02
   ...
Inserted 3 rows into py.activity_log
```

On Windows you can double-click the file. The window stays open until you press Enter. When the script runs without a console (Task Scheduler, cron, Airflow) it does not wait.

| Exit code | Meaning |
|---|---|
| 0 | Done, also when the hour had no events |
| 1 | API, token or database error. Nothing was inserted |
| 2 | Config error, e.g. a missing variable |

## Gotchas

- **Late events.** Most events show up in the log within 30 minutes, but Microsoft says the lag can be up to 60 minutes. If the script runs at 10:05 for 09:00-10:00, views from the end of the hour can be missing. Run it later in the hour, e.g. at :50. A proper fix (reload the last hours without duplicates) is planned.
- **Duplicates.** Each run inserts the hour again. If you run it twice for the same hour, you get the same rows twice. Delete them by time range before a manual re-run.
- **Times are UTC.** `ActivityTime` is UTC, convert it in your reports.
- **Hour 23:00.** The API accepts a range only inside one UTC day. The script asks for 23:00:00.000 to 23:59:59.999, so the last hour of the day works.
- **History.** The API returns only the last 28 days. To fill older data you need another source.
- **Limit.** The API allows 200 requests per hour for the tenant. One hourly run takes a few requests, so this is a problem only if other tools also call it.
- **ODBC Driver 18** encrypts the connection by default. If the server has a self-signed certificate, add `TrustServerCertificate=yes` to the connection string, or better install a trusted certificate.
- **MFA.** The username and password flow fails with `AADSTS50076` or `AADSTS50079` when MFA is required. Use a service principal.

## Tests

The tests do not call Power BI or SQL Server. HTTP is mocked with [responses](https://github.com/getsentry/responses), the database connection is a fake, and `pyodbc` is not imported.

```bash
pip install -r requirements-dev.txt
ruff check .
pytest
```

What is covered: config and table name check, the time window (incl. 23:00 and time zones), paging with empty pages, parsing of `CreationTime`, the parameterized insert and rollback, exit codes.

GitHub Actions runs the same checks on pushes to `main` and on pull requests.

## Links

- [Admin - Get Activity Events](https://learn.microsoft.com/en-us/rest/api/power-bi/admin/get-activity-events)
- [Track user activities in Power BI](https://learn.microsoft.com/en-us/fabric/enterprise/powerbi/service-admin-auditing)
- [Service principal for read-only admin APIs](https://learn.microsoft.com/en-us/fabric/admin/metadata-scanning-enable-read-only-apis)
