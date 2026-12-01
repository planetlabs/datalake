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

from datetime import datetime, timedelta, timezone

from .querier import Cursor, InvalidCursor, QueryResults, MAX_RESULTS, \
    DEFAULT_LOOKBACK_DAYS, LATEST_MAX_LOOKFORWARD_HOURS


_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_MS = timedelta(milliseconds=1)

_COLUMNS = '''id, what, "where", work_id, start, "end", path, hash, version,
create_time, size, extra'''

_INTERVAL = \
    '''tstzrange(start, coalesce("end", start), '[]') && %(interval)s'''

# Files that start before the window come only from the interval index, so
# the second branch can read the window in order from the btree index.
_TIME_QUERY = '''
(SELECT {cols} FROM datalake_records
  WHERE what = %(what)s {where}
    AND start < %(start)s AND {interval}
    AND (start, id) > (%(after_start)s, %(after_id)s)
  ORDER BY start, id LIMIT %(limit)s)
UNION ALL
(SELECT {cols} FROM datalake_records
  WHERE what = %(what)s {where}
    AND start BETWEEN %(start)s AND %(end)s
    AND (start, id) > (%(after_start)s, %(after_id)s)
  ORDER BY start, id LIMIT %(limit)s)
ORDER BY start, id
LIMIT %(limit)s
'''

_WORK_ID_QUERY = '''
SELECT {cols} FROM datalake_records
 WHERE work_id = %(work_id)s AND what = %(what)s {where}
   AND (start, id) > (%(after_start)s, %(after_id)s)
 ORDER BY start, id
 LIMIT %(limit)s
'''

_LATEST_QUERY = '''
SELECT {cols} FROM datalake_records
 WHERE what = %(what)s AND "where" = %(where)s
   AND start <= %(newest)s AND coalesce("end", start) >= %(oldest)s
 ORDER BY start DESC, create_time DESC NULLS LAST, id DESC
 LIMIT 1
'''

_WHERE = 'AND "where" = %(where)s'


def _to_datetime(ms):
    return _EPOCH + timedelta(milliseconds=int(ms))


def _to_ms(dt):
    return None if dt is None else (dt - _EPOCH) // _MS


class PostgresQuerier(object):

    def __init__(self, dsn, storage_url, max_connections=10):
        from psycopg.rows import dict_row
        from psycopg_pool import ConnectionPool
        self.storage_url = storage_url.rstrip('/')
        self._pool = ConnectionPool(
            dsn, min_size=1, max_size=max_connections, open=True,
            kwargs={'autocommit': True, 'row_factory': dict_row})

    def close(self):
        self._pool.close()

    def _fetch(self, sql, params):
        with self._pool.connection() as conn:
            return conn.execute(sql, params).fetchall()

    def query_by_time(self, start, end, what, where=None, cursor=None):
        from psycopg.types.range import Range
        start, end = _to_datetime(start), _to_datetime(end)
        params = dict(what=what, where=where, start=start, end=end,
                      interval=Range(start, end, '[]'),
                      limit=MAX_RESULTS + 1, **self._after(cursor))
        sql = _TIME_QUERY.format(cols=_COLUMNS, interval=_INTERVAL,
                                 where=_WHERE if where else '')
        return self._results(self._fetch(sql, params))

    def query_by_work_id(self, work_id, what, where=None, cursor=None):
        params = dict(work_id=work_id, what=what, where=where,
                      limit=MAX_RESULTS + 1, **self._after(cursor))
        sql = _WORK_ID_QUERY.format(cols=_COLUMNS,
                                    where=_WHERE if where else '')
        return self._results(self._fetch(sql, params))

    def query_latest(self, what, where, lookback_days=DEFAULT_LOOKBACK_DAYS):
        now = datetime.now(timezone.utc)
        today = now.replace(hour=0, minute=0, second=0, microsecond=0)
        params = dict(
            what=what, where=where,
            oldest=today - timedelta(days=lookback_days),
            newest=now + timedelta(hours=LATEST_MAX_LOOKFORWARD_HOURS))
        rows = self._fetch(_LATEST_QUERY.format(cols=_COLUMNS), params)
        if not rows:
            return None
        r = self._record(rows[0])
        return dict(url=r['url'], metadata=r['metadata'])

    def _after(self, cursor):
        if cursor is None:
            return dict(after_start=datetime.min.replace(tzinfo=timezone.utc),
                        after_id='')
        after = cursor.get('after')
        if not isinstance(after, list) or len(after) != 2:
            raise InvalidCursor('cursor is not from this datalake backend')
        return dict(after_start=_to_datetime(after[0]), after_id=after[1])

    def _results(self, rows):
        cursor = None
        if len(rows) > MAX_RESULTS:
            rows = rows[:MAX_RESULTS]
            last = rows[-1]
            cursor = Cursor(after=[_to_ms(last['start']), last['id']])
        return QueryResults([self._record(r) for r in rows], cursor)

    def _record(self, row):
        metadata = dict(row['extra'] or {})
        metadata.update(
            id=row['id'], what=row['what'], where=row['where'],
            work_id=row['work_id'], start=_to_ms(row['start']),
            end=_to_ms(row['end']), path=row['path'], hash=row['hash'],
            version=row['version'])
        r = dict(url='{}/{}/data'.format(self.storage_url, row['id']),
                 metadata=metadata)
        if row['create_time'] is not None:
            r['create_time'] = _to_ms(row['create_time'])
        if row['size'] is not None:
            r['size'] = row['size']
        return r
