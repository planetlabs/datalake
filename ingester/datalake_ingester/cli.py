import click
import os
from datalake.common.conf import load_config
from .ingester import Ingester
from .postgres_storage import PostgresStorage
from . import dynamodb_to_postgres
from datalake.common import Metadata
from datalake.common.errors import InsufficientConfiguration
from .log import configure_logging


DEFAULT_CONFIG = '/etc/datalake-ingester.env'


@click.group(invoke_without_command=True)
@click.version_option()
@click.option('-c', '--config',
              help='config file. The format is just a dotenv file')
@click.option('--storages',
              help='comma-separated storages that receive every record '
                   '(default: dynamodb).')
@click.option('--postgres-dsn',
              help='postgres connection string for the postgres storage.')
@click.option('-t', '--dynamodb-table',
              help='dynamodb table in which to store datalake records.')
@click.option('-r', '--aws-region',
              help='region to use for aws services (e.g., s3, dynamodb)')
@click.option('-k', '--report-key',
              help='key under which reports should be published.')
@click.option('-s', '--aws-s3-host',
              help='AWS s3 host (e.g., s3-us-gov-west-1.amazonaws.com)')
@click.option('-q', '--queue',
              help='name of the ingestion queue (e.g., datalake-sqs)')
@click.pass_context
def cli(ctx, **kwargs):
    conf = kwargs.pop('config')
    configure_logging()
    load_config(conf, DEFAULT_CONFIG, **kwargs)


def _subcommand_or_fail(ctx):
    if ctx.invoked_subcommand is None:
        ctx.fail('Please specify a command.')


@cli.command()
def listen():
    i = Ingester.from_config()
    i.listen()


@cli.command('create-postgres-schema')
def create_postgres_schema():
    PostgresStorage.from_config().create_schema()


def _ms(ctx, param, value):
    return None if value is None else Metadata.normalize_date(value)


@cli.command('load-postgres')
@click.option('--what', 'whats', multiple=True,
              help='load only this what. Repeat for more than one.')
@click.option('--where', 'wheres', multiple=True,
              help='load only this where. Repeat for more than one.')
@click.option('--start', callback=_ms,
              help='load only files that end at or after this time.')
@click.option('--end', callback=_ms,
              help='load only files that start at or before this time.')
@click.option('--segments', type=click.IntRange(1), default=1,
              show_default=True,
              help='number of parallel DynamoDB scan segments.')
def load_postgres(whats, wheres, start, end, segments):
    '''Copy records from the DynamoDB table into postgres.'''
    table_name = os.environ.get('DATALAKE_DYNAMODB_TABLE')
    if table_name is None:
        raise InsufficientConfiguration('Please specify a dynamodb table')
    PostgresStorage.from_config().create_schema()
    scanned, loaded = dynamodb_to_postgres.load(
        table_name, PostgresStorage.from_config, whats=whats, wheres=wheres,
        start=start, end=end, segments=segments,
        region=os.environ.get('AWS_REGION'))
    click.echo('scanned {} items, wrote {} rows'.format(scanned, loaded))
