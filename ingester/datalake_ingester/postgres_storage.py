# Copyright 2026 Planet Labs, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License"); you may not
# use this file except in compliance with the License. You may obtain a copy of
# the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
# WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
# License for the specific language governing permissions and limitations under
# the License.

import logging
import os

import simplejson as json
from datalake.common.errors import InsufficientConfiguration


SCHEMA = '''
CREATE EXTENSION IF NOT EXISTS btree_gist;
CREATE TABLE IF NOT EXISTS datalake_records (
    id text PRIMARY KEY,
    what text NOT NULL,
    "where" text NOT NULL,
    work_id text,
    start bigint NOT NULL,
    "end" bigint,
    url text NOT NULL,
    create_time bigint,
    size bigint,
    metadata jsonb NOT NULL,
    range_key text COLLATE "C"
        GENERATED ALWAYS AS ("where" || ':' || id) STORED,
    start_day bigint GENERATED ALWAYS AS (start / 86400000) STORED,
    span int8range GENERATED ALWAYS AS (int8range(
        least(start, coalesce("end", start)),
        greatest(start, coalesce("end", start)), '[]')) STORED
);
CREATE INDEX IF NOT EXISTS datalake_records_span
    ON datalake_records USING gist (what, "where", span);
CREATE INDEX IF NOT EXISTS datalake_records_what_day
    ON datalake_records (what, start_day, range_key);
CREATE INDEX IF NOT EXISTS datalake_records_what_where_day
    ON datalake_records (what, "where", start_day, range_key);
CREATE INDEX IF NOT EXISTS datalake_records_work_id
    ON datalake_records (work_id, what, range_key)
    WHERE work_id IS NOT NULL;
'''

_UPSERT = '''
INSERT INTO datalake_records
    (id, what, "where", work_id, start, "end", url, create_time, size,
     metadata)
VALUES
    (%(id)s, %(what)s, %(where)s, %(work_id)s, %(start)s, %(end)s, %(url)s,
     %(create_time)s, %(size)s, %(metadata)s)
ON CONFLICT (id) DO UPDATE SET
    what = EXCLUDED.what,
    "where" = EXCLUDED."where",
    work_id = EXCLUDED.work_id,
    start = EXCLUDED.start,
    "end" = EXCLUDED."end",
    url = EXCLUDED.url,
    create_time = EXCLUDED.create_time,
    size = EXCLUDED.size,
    metadata = EXCLUDED.metadata
'''


def _int_or_none(v):
    return None if v is None else int(v)


class PostgresStorage(object):
    '''store datalake records in postgres, one row per file'''

    def __init__(self, dsn):
        self.dsn = dsn
        self.logger = logging.getLogger('storage')
        self._conn = None

    @classmethod
    def from_config(cls):
        dsn = os.environ.get('DATALAKE_POSTGRES_DSN')
        if dsn is None:
            raise InsufficientConfiguration('Please specify a postgres DSN')
        return cls(dsn)

    @property
    def _connection(self):
        if self._conn is None or self._conn.closed or self._conn.broken:
            import psycopg
            self._conn = psycopg.connect(self.dsn, autocommit=True)
        return self._conn

    def create_schema(self):
        self._connection.execute(SCHEMA)

    def store(self, record):
        self._connection.execute(_UPSERT, self._params(record))

    def store_many(self, records):
        # Sorted ids give concurrent batches one lock order, so they cannot
        # deadlock on a file that both of them hold.
        params = sorted((self._params(r) for r in records),
                        key=lambda p: p['id'])
        with self._connection.transaction():
            with self._connection.cursor() as cur:
                cur.executemany(_UPSERT, params)

    def update(self, record):
        self.store(record)

    def _params(self, record):
        from psycopg.types.json import Jsonb
        m = record['metadata']
        return {
            'id': m['id'],
            'what': m['what'],
            'where': m['where'],
            'work_id': m.get('work_id'),
            'start': int(m['start']),
            'end': _int_or_none(m.get('end')),
            'url': record['url'],
            'create_time': _int_or_none(record.get('create_time')),
            'size': _int_or_none(record.get('size')),
            'metadata': Jsonb(dict(m), dumps=json.dumps),
        }
