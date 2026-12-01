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

import time

from datalake.common import DatalakeRecord
from .querier import Cursor, InvalidCursor, QueryResults, MAX_RESULTS, \
    DEFAULT_LOOKBACK_DAYS


_DAY_MS = DatalakeRecord.TIME_BUCKET_SIZE_IN_MS

_COLUMNS = 'url, metadata, create_time, size, range_key'

# The result order matches the DynamoDB querier. A DynamoDB time query reads
# one day bucket at a time, and a file shows up first in the bucket of its
# start day, or in the first queried bucket if it started earlier. Inside a
# bucket, DynamoDB sorts on "where:id".
_TIME_QUERY = '''
(SELECT {cols}, %(first_day)s::bigint AS sort_day
   FROM datalake_records
  WHERE what = %(what)s {where}
    AND start_day < %(first_day)s
    AND span && int8range(%(start)s, %(end)s, '[]')
    AND (%(first_day)s::bigint, range_key) > (%(after_day)s, %(after_key)s)
  ORDER BY range_key
  LIMIT %(limit)s)
UNION ALL
(SELECT {cols}, start_day AS sort_day
   FROM datalake_records
  WHERE what = %(what)s {where}
    AND start_day BETWEEN %(first_day)s AND %(last_day)s
    AND span && int8range(%(start)s, %(end)s, '[]')
    AND (start_day, range_key) > (%(after_day)s, %(after_key)s)
  ORDER BY start_day, range_key
  LIMIT %(limit)s)
ORDER BY sort_day, range_key
LIMIT %(limit)s
'''

_WORK_ID_QUERY = '''
SELECT {cols}
  FROM datalake_records
 WHERE work_id = %(work_id)s AND what = %(what)s {where}
   AND range_key > %(after_key)s
 ORDER BY range_key
 LIMIT %(limit)s
'''

# The DynamoDB querier walks back one day bucket at a time from today and
# picks the latest start in the first bucket that holds a file.
_LATEST_QUERY = '''
SELECT {cols}
  FROM datalake_records
 WHERE what = %(what)s AND "where" = %(where)s
   AND span && int8range(%(lo)s, %(hi)s, '[]')
 ORDER BY least(upper(span) - 1, %(hi)s) / %(day)s DESC,
          start DESC, create_time DESC NULLS LAST, range_key DESC
 LIMIT 1
'''

_WHERE = 'AND "where" = %(where)s'


class PostgresQuerier(object):

    def __init__(self, dsn, max_connections=10):
        from psycopg.rows import dict_row
        from psycopg_pool import ConnectionPool
        self._pool = ConnectionPool(
            dsn, min_size=1, max_size=max_connections, open=True,
            kwargs={'autocommit': True, 'row_factory': dict_row})

    def close(self):
        self._pool.close()

    def _fetch(self, sql, params):
        with self._pool.connection() as conn:
            return conn.execute(sql, params).fetchall()

    def query_by_time(self, start, end, what, where=None, cursor=None):
        after_day, after_key = self._after(cursor, (-1, ''))
        params = dict(
            what=what, where=where, start=int(start), end=int(end),
            first_day=int(start) // _DAY_MS, last_day=int(end) // _DAY_MS,
            after_day=after_day, after_key=after_key, limit=MAX_RESULTS + 1)
        sql = _TIME_QUERY.format(cols=_COLUMNS,
                                 where=_WHERE if where else '')
        rows = self._fetch(sql, params)
        return self._results(rows, lambda r: [r['sort_day'], r['range_key']])

    def query_by_work_id(self, work_id, what, where=None, cursor=None):
        _, after_key = self._after(cursor, (None, ''))
        params = dict(work_id=work_id, what=what, where=where,
                      after_key=after_key, limit=MAX_RESULTS + 1)
        sql = _WORK_ID_QUERY.format(cols=_COLUMNS,
                                    where=_WHERE if where else '')
        rows = self._fetch(sql, params)
        return self._results(rows, lambda r: [None, r['range_key']])

    def query_latest(self, what, where, lookback_days=DEFAULT_LOOKBACK_DAYS):
        today = int(time.time() * 1000) // _DAY_MS
        params = dict(what=what, where=where, day=_DAY_MS,
                      lo=(today - lookback_days) * _DAY_MS,
                      hi=(today + 1) * _DAY_MS - 1)
        rows = self._fetch(_LATEST_QUERY.format(cols=_COLUMNS), params)
        if not rows:
            return None
        return dict(url=rows[0]['url'], metadata=rows[0]['metadata'])

    def _after(self, cursor, default):
        if cursor is None:
            return default
        after = cursor.get('after')
        if not isinstance(after, list) or len(after) != 2:
            raise InvalidCursor('cursor is not from this datalake backend')
        return after

    def _results(self, rows, cursor_position):
        cursor = None
        if len(rows) > MAX_RESULTS:
            rows = rows[:MAX_RESULTS]
            cursor = Cursor(after=cursor_position(rows[-1]))
        return QueryResults([self._record(r) for r in rows], cursor)

    def _record(self, row):
        r = dict(url=row['url'], metadata=row['metadata'])
        for extra in ['create_time', 'size']:
            if row[extra] is not None:
                r[extra] = row[extra]
        return r
