import click
from datalake.common.conf import load_config
from .ingester import Ingester
from .postgres_storage import PostgresStorage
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
