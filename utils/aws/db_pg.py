import typing
import os
import json
import pandas as pd
import sqlalchemy as sa
from io import StringIO
import logging
import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger()
logger.setLevel("INFO")


def get_secret():

    secret_name = os.environ.get("INSIGHTS_DB_SECRET")
    region_name = os.environ.get("APARAGON_AWS_REGION")

    # Create a Secrets Manager client
    session = boto3.session.Session()
    client = session.client(
        service_name='secretsmanager',
        region_name=region_name
    )

    try:
        get_secret_value_response = client.get_secret_value(
            SecretId=secret_name
        )
    except ClientError as e:
        # For a list of exceptions thrown, see
        # https://docs.aws.amazon.com/secretsmanager/latest/apireference/API_GetSecretValue.html
        raise e

    secret = get_secret_value_response['SecretString']
    return secret


def write_data(df: pd.DataFrame, table_name: str, schema: str) -> None:
    """
    Write a pandas DataFrame to a PostgreSQL table.

    Args:
        df (pd.DataFrame): The DataFrame to be written to the database.
        table_name (str): The name of the target table in the database.
        schema (str): The schema name where the table is located.
        db_connection (Any): A database connection object.

    Returns:
        None
    """
    # Retreive PostgreSQL credentials
    secret = get_secret()
    user_cred = json.loads(secret)
    username = user_cred["username"]
    userpw = user_cred["password"]
    host_url = os.environ.get("INSIGHTS_DB_HOST")
    host_port = os.environ.get("INSIGHTS_DB_PORT")
    database_name = os.environ.get("INSIGHTS_DB_NAME")
 
    # Create SQLAlchemy engine
    engine = sa.create_engine(f"postgresql+psycopg2://{username}:{userpw}@{host_url}:{host_port}/{database_name}")

    # Write the DataFrame to the specified table
    rows_written = df.to_sql(
        name=table_name,          # Name of the target PostgreSQL table
        con=engine,            # SQLAlchemy engine
        if_exists="append",   # Action if table exists: "fail", "replace", or "append"
        index=False,           # Do not write DataFrame index as a column
        schema=schema,        # PostgreSQL schema (default: "public")
        method="multi",  # Batch inserts
        chunksize=1000   # Number of rows per batch (tune based on your data)
    )
    # logging.info(f"Rows written: {rows_written}")
    pass

 
def df_to_postgres_copy(df, table_name, engine: sa.Engine, schema="public"):
    """
    Write a pandas DataFrame to a PostgreSQL table using the COPY function.

    Args:
        df (pd.DataFrame): The DataFrame to be written to the database.
        table_name (str): The name of the target table in the database.
        engine (sa.Engine): database connection from sqlalchemy
        schema (str): The schema name where the table is located.

    Returns:
        None
    """
    pass
    # Extract connection parameters from the SQLAlchemy engine
    # conn_params = engine.url.query.get("connect_args", {})
    # conn = psycopg2.connect(
    #     dbname=engine.url.database,
    #     user=engine.url.username,
    #     password=engine.url.password,
    #     host=engine.url.host,
    #     port=engine.url.port,
    #     **conn_params
    # )
    
    # # Create a StringIO buffer to hold CSV data
    # buffer = StringIO()
    # df.to_csv(buffer, index=False, header=False)  # No index, no header (we'll define columns)
    # buffer.seek(0)  # Reset buffer pointer to start
    
    # try:
    #     with conn.cursor() as cur:
    #         # Define the COPY command (explicitly list columns to match DataFrame order)
    #         copy_sql = sql.SQL("""
    #             COPY {schema}.{table} (sale_id, product_name, sale_date, revenue, in_stock)
    #             FROM STDIN WITH (FORMAT CSV)
    #         """).format(
    #             schema=sql.Identifier(schema),
    #             table=sql.Identifier(table_name)
    #         )
    #         cur.copy_expert(sql=copy_sql, file=buffer)  # Execute COPY
    #     conn.commit()
    # except Exception as e:
    #     conn.rollback()
    #     raise e
    # finally:
    #     conn.close()
 

def read_data(table_name: str, schema: str, predicate: str=None) -> pd.DataFrame:
    """
    Read data from a PostgreSQL table into a pandas DataFrame.

    Args:
        table_name (str): The name of the table to read from.
        schema (str): The schema name where the table is located.
        db_connection (Any): A database connection object.

    Returns:
        pd.DataFrame: A pandas DataFrame containing the data from the specified table.
    """
    # Retreive PostgreSQL credentials
    secret = get_secret()
    user_cred = json.loads(secret)
    username = user_cred["username"]
    userpw = user_cred["password"]
    host_url = os.environ.get("INSIGHTS_DB_HOST")
    host_port = os.environ.get("INSIGHTS_DB_PORT")
    database_name = os.environ.get("INSIGHTS_DB_NAME")

    # Create SQLAlchemy engine
    engine = sa.create_engine(f"postgresql+psycopg2://{username}:{userpw}@{host_url}:{host_port}/{database_name}")

    # Read data from the specified table into a pandas DataFrame
    if predicate:
        query = f"SELECT * FROM {schema}.{table_name} WHERE {predicate}"
    else:
        query = f"SELECT * FROM {schema}.{table_name}"
    df = pd.read_sql(query, engine)

    return df


def execute_procedure(procedure_name: str, schema: str) -> None:
    """
    Execute a PostgreSQL stored procedure.

    Args:
        procedure_name (str): The name of the stored procedure to execute.
        schema (str): The schema name where the stored procedure is located.
        db_connection (Any): A database connection object.

    Returns:
        None
    """
    # Retreive PostgreSQL credentials
    secret = get_secret()
    user_cred = json.loads(secret)
    username = user_cred["username"]
    userpw = user_cred["password"]
    host_url = os.environ.get("INSIGHTS_DB_HOST")
    host_port = os.environ.get("INSIGHTS_DB_PORT")
    database_name = os.environ.get("INSIGHTS_DB_NAME")

    # Create SQLAlchemy engine
    engine = sa.create_engine(f"postgresql+psycopg2://{username}:{userpw}@{host_url}:{host_port}/{database_name}")

    # Execute the stored procedure
    with engine.connect() as connection:
        result = connection.execute(sa.text(f"CALL {schema}.{procedure_name}()"))

    return None