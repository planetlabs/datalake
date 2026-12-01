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
from datetime import datetime, timedelta, timezone

import simplejson as json
from datalake.common.errors import InsufficientConfiguration


SCHEMA = '''
CREATE EXTENSION IF NOT EXISTS btree_gist;
CREATE TABLE IF NOT EXISTS datalake_records (
    id text PRIMARY KEY,
    what text NOT NULL,
    "where" text NOT NULL,
    work_id text,
    start timestamptz NOT NULL,
    "end" timestamptz,
    path text NOT NULL,
    hash text NOT NULL,
    version smallint NOT NULL,
    create_time timestamptz,
    size bigint,
    extra jsonb
);
CREATE INDEX IF NOT EXISTS datalake_records_what_start
    ON datalake_records (what, start, id);
CREATE INDEX IF NOT EXISTS datalake_records_what_where_start
    ON datalake_records (what, "where", start, id);
CREATE INDEX IF NOT EXISTS datalake_records_interval
    ON datalake_records USING gist
    (what, "where", tstzrange(start, coalesce("end", start), '[]'));
CREATE INDEX IF NOT EXISTS datalake_records_work_id
    ON datalake_records (work_id, what, start, id)
    WHERE work_id IS NOT NULL;
'''

COLUMNS = ['id', 'what', 'where', 'work_id', 'start', 'end', 'path', 'hash',
           'version', 'create_time', 'size', 'extra']

METADATA_FIELDS = ['id', 'what', 'where', 'work_id', 'start', 'end', 'path',
                   'hash', 'version']

_UPSERT = '''
INSERT INTO datalake_records ({columns})
VALUES ({values})
ON CONFLICT (id) DO UPDATE SET {updates}
'''.format(
    columns=', '.join('"{}"'.format(c) for c in COLUMNS),
    values=', '.join('%({})s'.format(c) for c in COLUMNS),
    updates=', '.join('"{0}" = EXCLUDED."{0}"'.format(c)
                      for c in COLUMNS if c != 'id'))

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def ms_to_datetime(ms):
    if ms is None:
        return None
    return _EPOCH + timedelta(milliseconds=int(ms))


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
        if not record['url'].endswith('/{}/data'.format(m['id'])):
            # The API rebuilds the url from the id. This file's url will
            # come back wrong.
            self.logger.warning('url %s does not end in /%s/data',
                                record['url'], m['id'])
        extra = {k: v for k, v in m.items() if k not in METADATA_FIELDS}
        size = record.get('size')
        return {
            'id': m['id'],
            'what': m['what'],
            'where': m['where'],
            'work_id': m.get('work_id'),
            'start': ms_to_datetime(m['start']),
            'end': ms_to_datetime(m.get('end')),
            'path': m['path'],
            'hash': m['hash'],
            'version': int(m['version']),
            'create_time': ms_to_datetime(record.get('create_time')),
            'size': None if size is None else int(size),
            'extra': Jsonb(extra, dumps=json.dumps) if extra else None,
        }
