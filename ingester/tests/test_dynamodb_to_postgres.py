import psycopg
import pytest
from click.testing import CliRunner

from datalake.common import DatalakeRecord
from datalake.tests import generate_random_metadata
from datalake_ingester import PostgresStorage
from datalake_ingester import dynamodb_to_postgres
from datalake_ingester.postgres_storage import ms_to_datetime
from datalake_ingester.cli import cli


_DAY = DatalakeRecord.TIME_BUCKET_SIZE_IN_MS
_T0 = 1500000000000


def _ids(dsn):
    with psycopg.connect(dsn) as conn:
        rows = conn.execute('SELECT id FROM datalake_records').fetchall()
    return {r[0] for r in rows}


@pytest.fixture
def put_file(dynamodb_records_table):

    def put(**kwargs):
        m = generate_random_metadata()
        m.update(kwargs)
        buckets = DatalakeRecord.get_time_buckets_from_metadata(m)
        for b in buckets:
            dynamodb_records_table.put_item(
                Item=DatalakeRecord('s3://bucket/{}/data'.format(m['id']),
                                    m, b, _T0, 5))
        return m['id']

    return put


@pytest.fixture
def run_load(dynamodb_connection, postgres_storage):

    def run(**kwargs):
        return dynamodb_to_postgres.load(
            'records', lambda: PostgresStorage(postgres_storage.dsn),
            connection=dynamodb_connection, **kwargs)

    return run


def test_load_everything(put_file, run_load, postgres_dsn):
    ids = {put_file(start=_T0 + i, end=_T0 + i + 3 * _DAY) for i in range(5)}
    ids.add(put_file(start=_T0, end=None))
    scanned, written = run_load()
    assert scanned == 5 * 4 + 1
    assert _ids(postgres_dsn) == ids


def test_load_row_matches_record(put_file, run_load, postgres_dsn):
    file_id = put_file(start=_T0, end=_T0 + 10, work_id='job-1')
    run_load()
    with psycopg.connect(postgres_dsn) as conn:
        row = conn.execute(
            'SELECT create_time, size, start, "end", work_id '
            'FROM datalake_records WHERE id = %s', [file_id]).fetchone()
    assert row == (ms_to_datetime(_T0), 5, ms_to_datetime(_T0),
                   ms_to_datetime(_T0 + 10), 'job-1')


def test_filter_what_and_where(put_file, run_load, postgres_dsn):
    keep = put_file(what='keep', where='here')
    put_file(what='keep', where='there')
    put_file(what='drop', where='here')
    run_load(whats=['keep'], wheres=['here'])
    assert _ids(postgres_dsn) == {keep}


def test_filter_several_whats(put_file, run_load, postgres_dsn):
    a = put_file(what='aaa')
    b = put_file(what='bbb')
    put_file(what='ccc')
    run_load(whats=['aaa', 'bbb'])
    assert _ids(postgres_dsn) == {a, b}


def test_filter_time(put_file, run_load, postgres_dsn):
    before = put_file(start=_T0, end=_T0 + 10)
    overlaps_start = put_file(start=_T0 + 50, end=_T0 + 150)
    inside = put_file(start=_T0 + 120, end=None)
    put_file(start=_T0 + 90, end=None)
    after = put_file(start=_T0 + 300, end=_T0 + 400)
    run_load(start=_T0 + 100, end=_T0 + 200)
    assert _ids(postgres_dsn) == {overlaps_start, inside}
    assert before not in _ids(postgres_dsn)
    assert after not in _ids(postgres_dsn)


def test_segments(put_file, run_load, postgres_dsn):
    ids = {put_file(start=_T0 + i * _DAY, end=_T0 + i * _DAY + 2 * _DAY)
           for i in range(30)}
    scanned, written = run_load(segments=4)
    assert scanned == 30 * 3
    assert _ids(postgres_dsn) == ids


def test_load_twice(put_file, run_load, postgres_dsn):
    ids = {put_file() for i in range(3)}
    run_load()
    run_load()
    assert _ids(postgres_dsn) == ids


def test_cli(put_file, postgres_dsn, dynamodb_connection, monkeypatch):
    keep = put_file(what='keep', start=_T0, end=_T0)
    put_file(what='drop', start=_T0, end=_T0)
    monkeypatch.setenv('AWS_REGION', 'us-east-1')
    # load_config writes these; monkeypatch restores them after the test.
    monkeypatch.setenv('DATALAKE_DYNAMODB_TABLE', '')
    monkeypatch.setenv('DATALAKE_POSTGRES_DSN', '')
    result = CliRunner().invoke(cli, [
        '--dynamodb-table', 'records', '--postgres-dsn', postgres_dsn,
        'load-postgres', '--what', 'keep', '--start', str(_T0),
        '--end', '2017-07-14T02:40:00Z'])
    assert result.exit_code == 0, result.output
    assert 'scanned 2 items, wrote 1 rows' in result.output
    assert _ids(postgres_dsn) == {keep}
