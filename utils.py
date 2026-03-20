import logging
import pandas as pd
from airflow.providers.postgres.hooks.postgres import PostgresHook
from sqlalchemy import create_engine


def write_df_to_postgres(df, table_name, postgres_conn_id):
    """
    Write a pandas DataFrame to a Postgres table, truncating the table first.

    Args:
        df (pd.DataFrame): DataFrame to write
        table_name (str): Target table name
        postgres_conn_id (str): Airflow Postgres connection ID
    """
    try:
        hook = PostgresHook(postgres_conn_id=postgres_conn_id)
        engine = create_engine(hook.get_uri())

        with engine.connect() as connection:
            logging.info(f"Truncating table {table_name}...")
            connection.execute(f"TRUNCATE TABLE {table_name}")
            logging.info(f"Inserting data into {table_name}...")
            df.to_sql(table_name, con=connection, if_exists='append', index=False)
            logging.info(f"Data inserted successfully into {table_name}.")
    except Exception as e:
        logging.error(f"Error writing DataFrame to Postgres: {e}")
        raise
