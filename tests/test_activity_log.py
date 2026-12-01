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

    def executemany(self, sql, rows):
        if self.conn.fail:
            raise RuntimeError('insert failed')
        self.conn.calls.append((sql, list(rows), self.fast_executemany))

    def close(self):
        pass


class FakeConnection:
    def __init__(self, fail=False):
        self.fail = fail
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

def test_db_config_default_table():
    assert activity_log.load_db_config({'ACTIVITY_LOG_ODBC': 'DSN=x'}) == {
        'conn_str': 'DSN=x', 'table': 'py.activity_log'}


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


def test_insert_uses_parameters():
    conn = FakeConnection()
    rows = activity_log.to_rows([event(artifact="O'Brien's report")])
    activity_log.insert_rows(conn, 'py.activity_log', rows)
    sql, params, fast = conn.calls[0]
    assert sql == 'INSERT INTO py.activity_log (UserId, WorkSpaceName, ArtifactName, ActivityTime) VALUES (?, ?, ?, ?)'
    assert params == rows
    assert fast and conn.committed


def test_insert_rolls_back_on_error():
    conn = FakeConnection(fail=True)
    with pytest.raises(RuntimeError):
        activity_log.insert_rows(conn, 'py.activity_log', activity_log.to_rows([event()]))
    assert conn.rolled_back and not conn.committed


# Whole run

@pytest.fixture
def env(monkeypatch, client):
    monkeypatch.setenv('ACTIVITY_LOG_ODBC', 'DSN=test')
    monkeypatch.delenv('ACTIVITY_LOG_TABLE', raising=False)
    # Not a console, so run() must not wait for Enter
    monkeypatch.setattr('sys.stdin', io.StringIO())
    monkeypatch.setattr(activity_log, 'connect', lambda: client)
    start = datetime(2026, 11, 30, 9, tzinfo=UTC)
    monkeypatch.setattr(activity_log, 'last_full_hour', lambda: (start, start + timedelta(hours=1)))
    conns = []

    def connect_db(conn_str):
        assert conn_str == 'DSN=test'
        conns.append(FakeConnection())
        return conns[-1]

    monkeypatch.setattr(activity_log, 'connect_db', connect_db)
    return conns


def test_run_inserts_events(api, env, capsys):
    api.get(URL, json={'activityEventEntities': [event(), event(user='b')], 'lastResultSet': True})
    assert activity_log.run() == 0
    [conn] = env
    assert len(conn.calls[0][1]) == 2
    assert conn.committed and conn.closed
    assert 'Inserted 2 rows into py.activity_log' in capsys.readouterr().out


def test_run_without_events_does_not_touch_db(api, env, capsys):
    api.get(URL, json={'activityEventEntities': [], 'lastResultSet': True})
    assert activity_log.run() == 0
    assert env == []
    assert '0 ViewReport events' in capsys.readouterr().out


def test_run_api_error(api, env, capsys):
    api.get(URL, status=403, body='Forbidden')
    assert activity_log.run() == 1
    assert 'HTTP 403' in capsys.readouterr().out
    assert env == []


def test_run_config_error(env, monkeypatch, capsys):
    monkeypatch.delenv('ACTIVITY_LOG_ODBC')
    assert activity_log.run() == 2
    assert 'Config error' in capsys.readouterr().out
