import os
import re
import sys
import traceback
from datetime import datetime, timedelta, timezone

from pbi_client import ConfigError, PowerBIError, connect, load_dotenv_file

load_dotenv_file(os.path.dirname(os.path.abspath(__file__)))

ACTIVITY = 'ViewReport'
DEFAULT_TABLE = 'py.activity_log'
COLUMNS = ['UserId', 'WorkSpaceName', 'ArtifactName', 'ActivityTime']

# schema.table or [db].[schema].[table], no spaces or quotes
TABLE_RE = re.compile(r'^(\[?\w+\]?\.){0,2}\[?\w+\]?$')


# Read database settings from env
def load_db_config(env=None):
    env = os.environ if env is None else env
    conn_str = env.get('ACTIVITY_LOG_ODBC')
    if not conn_str:
        raise ConfigError('Missing environment variables: ACTIVITY_LOG_ODBC')
    table = env.get('ACTIVITY_LOG_TABLE') or DEFAULT_TABLE
    if not TABLE_RE.match(table):
        raise ConfigError(f'ACTIVITY_LOG_TABLE is not a valid table name: {table!r}')
    return {'conn_str': conn_str, 'table': table}


# Start and end of the last full hour in UTC
def last_full_hour(now=None):
    now = now or datetime.now(timezone.utc)
    end = now.astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0)
    return end - timedelta(hours=1), end


# API wants ISO 8601 UTC in single quotes
def format_time(value):
    return "'{}.{:03d}Z'".format(value.strftime('%Y-%m-%dT%H:%M:%S'), value.microsecond // 1000)


# Get activity events in [start, end). All pages, via continuationUri.
def get_activity_events(client, start, end, activity=ACTIVITY):
    # Start and end must be in the same UTC day, so 23:00-00:00 ends at 23:59:59.999
    last = end - timedelta(milliseconds=1)
    if start.date() != last.date():
        raise ValueError(f'{start} and {end} are not in the same UTC day')
    params = {
        'startDateTime': format_time(start),
        'endDateTime': format_time(last),
        '$filter': f"Activity eq '{activity}'",
    }
    return list(client.get_all('admin/activityevents', key='activityEventEntities', params=params,
                               action='Failed to get activity events'))


# CreationTime comes as '2023-05-23T08:06:47', sometimes with fraction or Z
def parse_time(value):
    value = value.rstrip('Z')
    if '.' in value:
        value, fraction = value.split('.', 1)
        value = f'{value}.{(fraction + "000000")[:6]}'
    return datetime.fromisoformat(value)


# Keep only the columns we load. Some events have no workspace or artifact name.
def to_rows(events):
    return [(e.get('UserId'), e.get('WorkSpaceName'), e.get('ArtifactName'), parse_time(e['CreationTime']))
            for e in events]


def insert_rows(conn, table, rows):
    sql = f"INSERT INTO {table} ({', '.join(COLUMNS)}) VALUES (?, ?, ?, ?)"
    cursor = conn.cursor()
    try:
        cursor.fast_executemany = True
        cursor.executemany(sql, rows)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()


def connect_db(conn_str):
    import pyodbc  # here, so tests do not need the ODBC driver
    return pyodbc.connect(conn_str)


# Load ViewReport events of the last full hour to SQL Server
def main():
    db = load_db_config()
    start, end = last_full_hour()
    client = connect()
    events = get_activity_events(client, start, end)
    rows = to_rows(events)
    print(f'{len(rows)} {ACTIVITY} events from {start:%Y-%m-%d %H:%M} to {end:%H:%M} UTC')
    for row in rows[:10]:
        print('  ', *row)
    if not rows:
        return 0
    conn = connect_db(db['conn_str'])
    try:
        insert_rows(conn, db['table'], rows)
    finally:
        conn.close()
    print(f'Inserted {len(rows)} rows into {db["table"]}')
    return 0


def run():
    try:
        exit_code = main()
    except ConfigError as e:
        print(f'Config error: {e}')
        exit_code = 2
    except PowerBIError as e:
        print(f'Error: {e}')
        exit_code = 1
    except Exception:
        traceback.print_exc()
        exit_code = 1
    # Keep the console open on double-click, do not block cron/Airflow
    if sys.stdin is not None and sys.stdin.isatty():
        input('Press Enter to exit...')
    return exit_code


if __name__ == '__main__':
    sys.exit(run())
