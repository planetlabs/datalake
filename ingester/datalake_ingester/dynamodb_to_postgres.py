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
from concurrent.futures import ThreadPoolExecutor

import boto3
from boto3.dynamodb.conditions import Attr


logger = logging.getLogger('dynamodb_to_postgres')


def scan_filter(whats=None, wheres=None, start=None, end=None):
    '''DynamoDB filter for records that match every given criterion'''
    conditions = []
    if whats:
        conditions.append(Attr('metadata.what').is_in(list(whats)))
    if wheres:
        conditions.append(Attr('metadata.where').is_in(list(wheres)))
    if end is not None:
        conditions.append(Attr('metadata.start').lte(end))
    if start is not None:
        # The same overlap rule as the querier: a file with no end must
        # start inside the interval.
        no_end = Attr('metadata.end').not_exists() | \
            Attr('metadata.end').attribute_type('NULL')
        conditions.append(
            Attr('metadata.end').gte(start) |
            (no_end & Attr('metadata.start').gte(start)))
    if not conditions:
        return None
    f = conditions[0]
    for c in conditions[1:]:
        f = f & c
    return f


def _scan_segment(table, segment, total_segments, filter_expression,
                  storage):
    kwargs = dict(Segment=segment, TotalSegments=total_segments)
    if filter_expression is not None:
        kwargs['FilterExpression'] = filter_expression
    scanned = 0
    loaded = 0
    while True:
        response = table.scan(**kwargs)
        scanned += response['ScannedCount']
        # Each file has one item per day bucket. Keep one per file.
        records = {r['metadata']['id']: r for r in response['Items']}
        if records:
            storage.store_many(list(records.values()))
            loaded += len(records)
        logger.info('segment %d: scanned %d items, wrote %d rows',
                    segment, scanned, loaded)
        if 'LastEvaluatedKey' not in response:
            return scanned, loaded
        kwargs['ExclusiveStartKey'] = response['LastEvaluatedKey']


def load(table_name, storage_factory, whats=None, wheres=None, start=None,
         end=None, segments=1, region=None, connection=None):
    '''copy matching DynamoDB records into Postgres

    storage_factory returns a new PostgresStorage. Each scan segment runs in
    its own thread with its own storage connection. Returns (items scanned,
    rows written). A file that spans several day buckets can be written once
    per segment that holds one of its items; the upsert makes that harmless.
    '''
    f = scan_filter(whats, wheres, start, end)

    def run(segment):
        dynamodb = connection or boto3.session.Session().resource(
            'dynamodb', region_name=region)
        return _scan_segment(dynamodb.Table(table_name), segment, segments,
                             f, storage_factory())

    with ThreadPoolExecutor(max_workers=segments) as pool:
        results = list(pool.map(run, range(segments)))
    return (sum(r[0] for r in results), sum(r[1] for r in results))
