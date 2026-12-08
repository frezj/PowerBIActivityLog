import io
from datetime import datetime, timedelta, timezone

import pytest
from responses import matchers

import activity_log
from pbi_client import API_URL, ConfigError

URL = f'{API_URL}/admin/activityevents'
UTC = timezone.utc


def event(user='anna@example.com', workspace='Sales', artifact='Daily sales', time='2026-11-30T09:15:02'):
    e = {'Id': 'x', 'Activity': 'ViewReport', 'UserId': user, 'CreationTime': time}
    if workspace is not None:
        e['WorkSpaceName'] = workspace
    if artifact is not None:
        e['ArtifactName'] = artifact
    return e


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self.fast_executemany = False
        self.rowcount = -1

    def execute(self, sql, params=()):
        self.conn.executed.append((sql, params))
        self.rowcount = self.conn.deleted

    def fetchone(self):
        return (self.conn.last_loaded,)

    def executemany(self, sql, rows):
        if self.conn.fail:
            raise RuntimeError('insert failed')
        self.conn.calls.append((sql, list(rows), self.fast_executemany))

    def close(self):
        pass


class FakeConnection:
    def __init__(self, fail=False, last_loaded=None, deleted=0):
        self.fail = fail
        self.last_loaded = last_loaded
        self.deleted = deleted
        self.executed = []
        self.calls = []
        self.committed = self.rolled_back = self.closed = False

    def cursor(self):
        return FakeCursor(self)

    def commit(self):
        self.committed = True

    def rollback(self):
        self.rolled_back = True

    def close(self):
        self.closed = True


# Config

def test_db_config_defaults():
    assert activity_log.load_db_config({'ACTIVITY_LOG_ODBC': 'DSN=x'}) == {
        'conn_str': 'DSN=x', 'table': 'py.activity_log', 'reload_hours': 2}


def test_db_config_reload_hours():
    config = activity_log.load_db_config({'ACTIVITY_LOG_ODBC': 'x', 'ACTIVITY_LOG_RELOAD_HOURS': '0'})
    assert config['reload_hours'] == 0


@pytest.mark.parametrize('value', ['-1', '1.5', 'two'])
def test_db_config_bad_reload_hours(value):
    with pytest.raises(ConfigError, match='ACTIVITY_LOG_RELOAD_HOURS'):
        activity_log.load_db_config({'ACTIVITY_LOG_ODBC': 'x', 'ACTIVITY_LOG_RELOAD_HOURS': value})


def test_db_config_needs_connection_string():
    with pytest.raises(ConfigError, match='ACTIVITY_LOG_ODBC'):
        activity_log.load_db_config({})


@pytest.mark.parametrize('table', ['activity_log', 'py.activity_log', '[DWH].[py].[activity_log]'])
def test_valid_table_names(table):
    assert activity_log.load_db_config({'ACTIVITY_LOG_ODBC': 'x', 'ACTIVITY_LOG_TABLE': table})['table'] == table


@pytest.mark.parametrize('table', ['log; DROP TABLE x', 'a.b.c.d', "py.'log'", 'py. log'])
def test_invalid_table_names(table):
    with pytest.raises(ConfigError):
        activity_log.load_db_config({'ACTIVITY_LOG_ODBC': 'x', 'ACTIVITY_LOG_TABLE': table})


# Time window

def test_last_full_hour():
    start, end = activity_log.last_full_hour(datetime(2026, 11, 30, 10, 17, 33, tzinfo=UTC))
    assert (start, end) == (datetime(2026, 11, 30, 9, tzinfo=UTC), datetime(2026, 11, 30, 10, tzinfo=UTC))


def test_last_full_hour_converts_to_utc():
    now = datetime(2026, 12, 1, 1, 30, tzinfo=timezone(timedelta(hours=3)))
    start, end = activity_log.last_full_hour(now)
    assert (start, end) == (datetime(2026, 11, 30, 21, tzinfo=UTC), datetime(2026, 11, 30, 22, tzinfo=UTC))


NOW = datetime(2026, 11, 30, 10, 5, tzinfo=UTC)


def test_window_from_last_loaded_hour():
    # Last row at 09:58, so 09:00 is reloaded and two hours before it
    start, end = activity_log.load_window(NOW, datetime(2026, 11, 30, 9, 58), reload_hours=2)
    assert (start, end) == (datetime(2026, 11, 30, 7, tzinfo=UTC), datetime(2026, 11, 30, 10, tzinfo=UTC))


def test_window_after_quiet_night():
    start, end = activity_log.load_window(NOW, datetime(2026, 11, 29, 19, 40), reload_hours=2)
    assert start == datetime(2026, 11, 29, 17, tzinfo=UTC)
    assert end == datetime(2026, 11, 30, 10, tzinfo=UTC)


def test_window_empty_table():
    start, end = activity_log.load_window(NOW, None, reload_hours=2)
    assert (start, end) == (datetime(2026, 11, 30, 7, tzinfo=UTC), datetime(2026, 11, 30, 10, tzinfo=UTC))


def test_window_no_reload():
    start, end = activity_log.load_window(NOW, datetime(2026, 11, 30, 9, 58), reload_hours=0)
    assert (start, end) == (datetime(2026, 11, 30, 9, tzinfo=UTC), datetime(2026, 11, 30, 10, tzinfo=UTC))


def test_window_from_args():
    start, end = activity_log.load_window(NOW, None, start=datetime(2026, 11, 20, tzinfo=UTC),
                                          end=datetime(2026, 11, 21, 6, tzinfo=UTC))
    assert (start, end) == (datetime(2026, 11, 20, tzinfo=UTC), datetime(2026, 11, 21, 6, tzinfo=UTC))


def test_window_end_not_after_last_full_hour():
    _, end = activity_log.load_window(NOW, None, end=datetime(2026, 12, 5, tzinfo=UTC))
    assert end == datetime(2026, 11, 30, 10, tzinfo=UTC)


def test_window_not_older_than_retention(capsys):
    # Rows older than 28 days must not be deleted, the API cannot give them back
    start, _ = activity_log.load_window(NOW, None, start=datetime(2026, 10, 1, tzinfo=UTC))
    assert start == datetime(2026, 11, 2, 11, tzinfo=UTC)
    assert 'keeps 28 days' in capsys.readouterr().out


def test_window_start_after_end():
    with pytest.raises(ConfigError, match='Nothing to load'):
        activity_log.load_window(NOW, None, start=datetime(2026, 11, 30, 8, tzinfo=UTC),
                                 end=datetime(2026, 11, 30, 8, tzinfo=UTC))


def test_day_chunks():
    start = datetime(2026, 11, 29, 17, tzinfo=UTC)
    assert activity_log.day_chunks(start, datetime(2026, 12, 1, 10, tzinfo=UTC)) == [
        (start, datetime(2026, 11, 30, tzinfo=UTC)),
        (datetime(2026, 11, 30, tzinfo=UTC), datetime(2026, 12, 1, tzinfo=UTC)),
        (datetime(2026, 12, 1, tzinfo=UTC), datetime(2026, 12, 1, 10, tzinfo=UTC)),
    ]


def test_day_chunks_ends_at_midnight():
    start = datetime(2026, 11, 30, 21, tzinfo=UTC)
    assert activity_log.day_chunks(start, datetime(2026, 12, 1, tzinfo=UTC)) == [
        (start, datetime(2026, 12, 1, tzinfo=UTC))]


@pytest.mark.parametrize('value, expected', [
    ('2026-11-30', datetime(2026, 11, 30, tzinfo=UTC)),
    ('2026-11-30T09', datetime(2026, 11, 30, 9, tzinfo=UTC)),
    ('2026-11-30T09:45', datetime(2026, 11, 30, 9, tzinfo=UTC)),
    ('2026-11-30T12:00+03:00', datetime(2026, 11, 30, 9, tzinfo=UTC)),
])
def test_parse_hour_arg(value, expected):
    assert activity_log.parse_hour_arg(value) == expected


def test_bad_date_arg():
    with pytest.raises(SystemExit):
        activity_log.parse_args(['--from', '30.11.2026'])


def test_last_hour_of_day_stays_in_one_day(api, client):
    api.get(URL, json={'activityEventEntities': [], 'lastResultSet': True}, match=[matchers.query_param_matcher({
        'startDateTime': "'2026-11-30T23:00:00.000Z'",
        'endDateTime': "'2026-11-30T23:59:59.999Z'",
        '$filter': "Activity eq 'ViewReport'",
    })])
    start = datetime(2026, 11, 30, 23, tzinfo=UTC)
    assert activity_log.get_activity_events(client, start, start + timedelta(hours=1)) == []


def test_range_over_two_days_is_rejected(client):
    start = datetime(2026, 11, 30, 23, tzinfo=UTC)
    with pytest.raises(ValueError):
        activity_log.get_activity_events(client, start, start + timedelta(hours=2))


def test_range_over_two_days_uses_two_requests(api, client):
    api.get(URL, json={'activityEventEntities': [event(user='a')], 'lastResultSet': True},
            match=[matchers.query_param_matcher({
                'startDateTime': "'2026-11-29T22:00:00.000Z'",
                'endDateTime': "'2026-11-29T23:59:59.999Z'",
                '$filter': "Activity eq 'ViewReport'"})])
    api.get(URL, json={'activityEventEntities': [event(user='b')], 'lastResultSet': True},
            match=[matchers.query_param_matcher({
                'startDateTime': "'2026-11-30T00:00:00.000Z'",
                'endDateTime': "'2026-11-30T01:59:59.999Z'",
                '$filter': "Activity eq 'ViewReport'"})])
    events = activity_log.get_events_range(client, datetime(2026, 11, 29, 22, tzinfo=UTC),
                                           datetime(2026, 11, 30, 2, tzinfo=UTC))
    assert [e['UserId'] for e in events] == ['a', 'b']


# Paging

def test_all_pages_are_loaded(api, client):
    next1 = f'{URL}?continuationToken=%27page2%27'
    next2 = f'{URL}?continuationToken=%27page3%27'
    api.get(URL, json={'activityEventEntities': [event(user='a')], 'continuationUri': next1,
                       'lastResultSet': False})
    # The API can return an empty page in the middle
    api.get(next1, json={'activityEventEntities': [], 'continuationUri': next2, 'lastResultSet': False})
    api.get(next2, json={'activityEventEntities': [event(user='b'), event(user='c')], 'continuationUri': None,
                         'lastResultSet': True})
    start = datetime(2026, 11, 30, 9, tzinfo=UTC)
    events = activity_log.get_activity_events(client, start, start + timedelta(hours=1))
    assert [e['UserId'] for e in events] == ['a', 'b', 'c']
    # The query is only sent with the first request, continuationUri has the rest
    assert 'startDateTime' in api.calls[0].request.url
    assert 'startDateTime' not in api.calls[1].request.url


# Rows

@pytest.mark.parametrize('value, expected', [
    ('2026-11-30T09:15:02', datetime(2026, 11, 30, 9, 15, 2)),
    ('2026-11-30T09:15:02Z', datetime(2026, 11, 30, 9, 15, 2)),
    ('2026-11-30T09:15:02.5Z', datetime(2026, 11, 30, 9, 15, 2, 500000)),
    ('2026-11-30T09:15:02.1234567', datetime(2026, 11, 30, 9, 15, 2, 123456)),
])
def test_parse_time(value, expected):
    assert activity_log.parse_time(value) == expected


def test_rows_keep_quotes_and_missing_fields():
    rows = activity_log.to_rows([event(artifact="O'Brien's report"), event(workspace=None, artifact=None)])
    assert rows == [
        ('anna@example.com', 'Sales', "O'Brien's report", datetime(2026, 11, 30, 9, 15, 2)),
        ('anna@example.com', None, None, datetime(2026, 11, 30, 9, 15, 2)),
    ]


def test_rows_drop_fraction_of_second():
    # datetime2(0) would round it up to 10:00:00, the next hour
    [row] = activity_log.to_rows([event(time='2026-11-30T09:59:59.6Z')])
    assert row[3] == datetime(2026, 11, 30, 9, 59, 59)


# Database

START = datetime(2026, 11, 30, 7, tzinfo=UTC)
END = datetime(2026, 11, 30, 10, tzinfo=UTC)


def test_last_loaded():
    conn = FakeConnection(last_loaded=datetime(2026, 11, 30, 9, 58))
    assert activity_log.get_last_loaded(conn, 'py.activity_log') == datetime(2026, 11, 30, 9, 58)
    assert conn.executed == [('SELECT MAX(ActivityTime) FROM py.activity_log', ())]


def test_replace_deletes_window_and_inserts():
    conn = FakeConnection(deleted=5)
    rows = activity_log.to_rows([event(artifact="O'Brien's report")])
    assert activity_log.replace_rows(conn, 'py.activity_log', START, END, rows) == 5
    # Naive UTC, same as in the table
    assert conn.executed == [('DELETE FROM py.activity_log WHERE ActivityTime >= ? AND ActivityTime < ?',
                              (datetime(2026, 11, 30, 7), datetime(2026, 11, 30, 10)))]
    sql, params, fast = conn.calls[0]
    assert sql == 'INSERT INTO py.activity_log (UserId, WorkSpaceName, ArtifactName, ActivityTime) VALUES (?, ?, ?, ?)'
    assert params == rows
    assert fast and conn.committed


def test_replace_without_rows_only_deletes():
    # executemany fails on an empty list in pyodbc
    conn = FakeConnection()
    activity_log.replace_rows(conn, 'py.activity_log', START, END, [])
    assert len(conn.executed) == 1 and conn.calls == []
    assert conn.committed


def test_replace_rolls_back_on_error():
    conn = FakeConnection(fail=True)
    with pytest.raises(RuntimeError):
        activity_log.replace_rows(conn, 'py.activity_log', START, END, activity_log.to_rows([event()]))
    assert conn.rolled_back and not conn.committed


# Whole run

class FrozenDatetime(datetime):
    @classmethod
    def now(cls, tz=None):
        return NOW.astimezone(tz)


@pytest.fixture
def env(monkeypatch, client):
    monkeypatch.setenv('ACTIVITY_LOG_ODBC', 'DSN=test')
    monkeypatch.delenv('ACTIVITY_LOG_TABLE', raising=False)
    monkeypatch.delenv('ACTIVITY_LOG_RELOAD_HOURS', raising=False)
    # Not a console, so run() must not wait for Enter
    monkeypatch.setattr('sys.stdin', io.StringIO())
    monkeypatch.setattr(activity_log, 'connect', lambda: client)
    monkeypatch.setattr(activity_log, 'datetime', FrozenDatetime)
    db = {'last_loaded': datetime(2026, 11, 30, 9, 58), 'conns': []}

    def connect_db(conn_str):
        assert conn_str == 'DSN=test'
        db['conns'].append(FakeConnection(last_loaded=db['last_loaded'], deleted=3))
        return db['conns'][-1]

    monkeypatch.setattr(activity_log, 'connect_db', connect_db)
    return db


def window_matcher(start, end):
    return [matchers.query_param_matcher({
        'startDateTime': start, 'endDateTime': end, '$filter': "Activity eq 'ViewReport'"})]


def test_run_reloads_last_hours(api, env, capsys):
    api.get(URL, json={'activityEventEntities': [event(), event(user='b')], 'lastResultSet': True},
            match=window_matcher("'2026-11-30T07:00:00.000Z'", "'2026-11-30T09:59:59.999Z'"))
    assert activity_log.run([]) == 0
    [conn] = env['conns']
    assert conn.executed[0][0].startswith('SELECT MAX')
    assert conn.executed[1][1] == (datetime(2026, 11, 30, 7), datetime(2026, 11, 30, 10))
    assert len(conn.calls[0][1]) == 2
    assert conn.committed and conn.closed
    out = capsys.readouterr().out
    assert '2 ViewReport events from 2026-11-30 07:00 to 2026-11-30 10:00 UTC' in out
    assert 'Deleted 3 old rows, inserted 2 rows into py.activity_log' in out


def test_run_twice_gives_same_rows(api, env):
    # The fake table: rows in the window are deleted, then inserted
    table = []
    for _ in range(2):
        api.get(URL, json={'activityEventEntities': [event(), event(user='b')], 'lastResultSet': True})
        assert activity_log.run([]) == 0
        conn = env['conns'][-1]
        start, end = conn.executed[1][1]
        table = [r for r in table if not start <= r[3] < end] + conn.calls[0][1]
    assert len(table) == 2


def test_run_from_arg_skips_last_loaded(api, env):
    api.get(URL, json={'activityEventEntities': [], 'lastResultSet': True},
            match=window_matcher("'2026-11-28T00:00:00.000Z'", "'2026-11-28T23:59:59.999Z'"))
    assert activity_log.run(['--from', '2026-11-28', '--to', '2026-11-29']) == 0
    [conn] = env['conns']
    assert len(conn.executed) == 1 and conn.executed[0][0].startswith('DELETE')


def test_run_empty_hours_still_delete(api, env, capsys):
    # Events can be deleted from the window only by a reload, so the window is cleared even with 0 events
    api.get(URL, json={'activityEventEntities': [], 'lastResultSet': True})
    assert activity_log.run([]) == 0
    [conn] = env['conns']
    assert conn.executed[1][0].startswith('DELETE') and conn.calls == []
    assert '0 ViewReport events' in capsys.readouterr().out


def test_run_api_error_does_not_delete(api, env, capsys):
    api.get(URL, status=403, body='Forbidden')
    assert activity_log.run([]) == 1
    assert 'HTTP 403' in capsys.readouterr().out
    [conn] = env['conns']
    assert len(conn.executed) == 1 and conn.closed


def test_run_config_error(env, monkeypatch, capsys):
    monkeypatch.delenv('ACTIVITY_LOG_ODBC')
    assert activity_log.run([]) == 2
    assert 'Config error' in capsys.readouterr().out
    assert env['conns'] == []
