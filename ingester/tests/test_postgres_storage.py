from decimal import Decimal

import psycopg

from datalake.common import DatalakeRecord
from datalake_ingester import Ingester
from datalake_ingester.postgres_storage import ms_to_datetime


def _rows(dsn):
    with psycopg.connect(dsn) as conn:
        cur = conn.execute('SELECT * FROM datalake_records ORDER BY id')
        names = [d.name for d in cur.description]
        return [dict(zip(names, r)) for r in cur.fetchall()]


def _records(metadata, url=None, create_time=1500000000123, size=42):
    url = url or 's3://bucket/{}/data'.format(metadata['id'])
    buckets = DatalakeRecord.get_time_buckets_from_metadata(metadata)
    return [DatalakeRecord(url, metadata, b, create_time, size)
            for b in buckets]


def test_one_row_per_file(postgres_storage, postgres_dsn, random_metadata):
    random_metadata['start'] = 1500000000000
    random_metadata['end'] = 1500000000000 + 3 * 24 * 3600 * 1000
    records = _records(random_metadata)
    assert len(records) == 4
    for r in records:
        postgres_storage.store(r)
    rows = _rows(postgres_dsn)
    assert len(rows) == 1
    row = rows[0]
    assert row['id'] == random_metadata['id']
    assert row['what'] == random_metadata['what']
    assert row['where'] == random_metadata['where']
    assert row['work_id'] == random_metadata['work_id']
    assert row['start'] == ms_to_datetime(random_metadata['start'])
    assert row['end'] == ms_to_datetime(random_metadata['end'])
    assert row['path'] == random_metadata['path']
    assert row['hash'] == random_metadata['hash']
    assert row['version'] == 0
    assert row['create_time'] == ms_to_datetime(1500000000123)
    assert row['size'] == 42
    assert row['extra'] is None
    assert set(row) == {'id', 'what', 'where', 'work_id', 'start', 'end',
                        'path', 'hash', 'version', 'create_time', 'size',
                        'extra'}


def test_no_end(postgres_storage, postgres_dsn, random_metadata):
    random_metadata['end'] = None
    postgres_storage.store(_records(random_metadata)[0])
    assert _rows(postgres_dsn)[0]['end'] is None


def test_update_overwrites(postgres_storage, postgres_dsn, random_metadata):
    postgres_storage.store(_records(random_metadata, size=1)[0])
    postgres_storage.update(_records(random_metadata, size=2)[0])
    rows = _rows(postgres_dsn)
    assert [r['size'] for r in rows] == [2]


def test_extra_metadata_kept(postgres_storage, postgres_dsn,
                             random_metadata):
    random_metadata['color'] = 'blue'
    postgres_storage.store(_records(random_metadata)[0])
    assert _rows(postgres_dsn)[0]['extra'] == {'color': 'blue'}


def test_decimal_values(postgres_storage, postgres_dsn, random_metadata):
    record = _records(random_metadata)[0]
    record['metadata']['start'] = Decimal(random_metadata['start'])
    record['size'] = Decimal(7)
    postgres_storage.store(record)
    row = _rows(postgres_dsn)[0]
    assert row['size'] == 7
    assert row['start'] == ms_to_datetime(random_metadata['start'])


def test_create_schema_twice(postgres_storage):
    postgres_storage.create_schema()


def test_reconnects_after_close(postgres_storage, postgres_dsn,
                                random_metadata):
    postgres_storage.store(_records(random_metadata)[0])
    postgres_storage._conn.close()
    postgres_storage.store(_records(random_metadata)[0])
    assert len(_rows(postgres_dsn)) == 1


def test_ingest_into_postgres(postgres_storage, postgres_dsn,
                              s3_file_from_metadata, random_metadata):
    url = 's3://foo/{}/data'.format(random_metadata['id'])
    s3_file_from_metadata(url, random_metadata)
    Ingester([postgres_storage]).ingest(url)
    rows = _rows(postgres_dsn)
    assert [r['id'] for r in rows] == [random_metadata['id']]
