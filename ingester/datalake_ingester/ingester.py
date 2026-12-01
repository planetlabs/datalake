from datalake.common import DatalakeRecord, InvalidDatalakeMetadata
from datalake.common.errors import InsufficientConfiguration, \
    UnsupportedTimeRange, NoSuchDatalakeFile, UnsupportedS3Event
from .s3_notification import S3Notification
import os
import time
import logging
from .storage import DynamoDBStorage
from .postgres_storage import PostgresStorage
from .queue import SQSQueue
from .reporter import SNSReporter
from .errors import InvalidS3Notification, InvalidS3Event


logger = logging.getLogger('ingester')


# This is a list of exceptions that we may encounter that do not compromise our
# ability to ingest. These we simply wish to log, report, and move on.
SAFE_EXCEPTIONS = [
    InvalidS3Notification,
    InvalidS3Event,
    UnsupportedTimeRange,
    NoSuchDatalakeFile,
    InvalidDatalakeMetadata,
    UnsupportedS3Event
]

class IngesterReport(dict):

    def start(self):
        self.start = time.time()
        self['start'] = int(self.start * 1000)
        self.records = {}
        return self

    def add_record(self, r):
        self.records[r['url']] = r

    def end(self):
        self['status'] = 'success'
        self._finalize_report()
        return self

    def error(self, message):
        self['status'] = 'error'
        self['message'] = message
        self._finalize_report()
        return self

    def _finalize_report(self):
        self._set_records()
        self._set_duration()

    def _set_duration(self):
        self['duration'] = time.time() - self.start

    def _set_records(self):
        self['records'] = [self._make_record(r) for r in self.records.values()]

    def _make_record(self, r):
        return {
            'url': r['url'],
            'size': r['size'],
            'create_time': r['create_time'],
            'metadata': r['metadata']
        }


STORAGES = {
    'dynamodb': DynamoDBStorage,
    'postgres': PostgresStorage,
}


def storages_from_config():
    names = os.environ.get('DATALAKE_STORAGES', 'dynamodb')
    storages = []
    for name in [n.strip() for n in names.split(',') if n.strip()]:
        if name not in STORAGES:
            msg = 'Unknown storage {}. Choose from: {}'
            raise InsufficientConfiguration(
                msg.format(name, ', '.join(sorted(STORAGES))))
        storages.append(STORAGES[name].from_config())
    if not storages:
        raise InsufficientConfiguration('Please configure a storage')
    return storages


class Ingester(object):

    def __init__(self, storages, queue=None, reporter=None):
        self.storages = storages
        self.queue = queue
        self.reporter = reporter

    @classmethod
    def from_config(cls):
        storages = storages_from_config()
        queue = SQSQueue.from_config()
        reporter = SNSReporter.from_config()
        return cls(storages, queue=queue, reporter=reporter)

    def ingest(self, url):
        '''ingest the metadata associated with the given url'''
        records = DatalakeRecord.list_from_url(url)
        for r in records:
            for s in self.storages:
                s.store(r)

    def handler(self, msg):
        ir = IngesterReport().start()
        try:
            self._handler(msg, ir)
            ir.end()
        except Exception as e:
            logger.exception(e)
            ir.error(str(e))
            if type(e) not in SAFE_EXCEPTIONS:
                raise
        finally:
            self._report(ir)

    def _handler(self, s3_notification, ir):

        n = S3Notification(s3_notification)
        for e in n.events:
            if e.event_name == 'ObjectCreated:Put':
                self._add_records(e.datalake_records, ir)
            elif e.event_name == 'ObjectCreated:Copy':
                self._update_records(e.datalake_records, ir)
            elif e.event_name == 'ObjectCreated:CompleteMultipartUpload':
                self._add_records(e.datalake_records, ir)
            else:
                msg = 'Datalake does not support S3 publish event type {}.'
                msg = msg.format(e.event_name)
                raise UnsupportedS3Event(msg)

    def _add_records(self, datalake_records, ir):
        for r in datalake_records:
            ir.add_record(r)
            for s in self.storages:
                s.store(r)

    def _update_records(self, datalake_records, ir):
        for r in datalake_records:
            ir.add_record(r)
            for s in self.storages:
                s.update(r)

    def _report(self, r):
        if self.reporter is None:
            return
        self.reporter.report(r)

    def listen(self, timeout=None):
        '''listen to the queue, ingest what you hear, and report'''
        if not self.queue:
            raise InsufficientConfiguration('No queue configured.')

        self.queue.set_handler(self.handler)
        self.queue.drain(timeout=timeout)
