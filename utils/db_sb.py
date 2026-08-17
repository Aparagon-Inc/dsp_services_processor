"""db_sb - Database adapter for accessing the database within Supabase
"""

import os
import typing_extensions
import pandas as pd
import supabase as sb


def get_client(schema: str) -> sb.Client:
    """
    Get a Supabase client.
    """
    Clienturl: str = os.environ.get("SUPABASE_URL")
    key: str = os.environ.get("SUPABASE_KEY")
    supabase: sb.Client = sb.create_client(
        Clienturl,
        key,
        sb.ClientOptions(
            schema="isl"
        ))
    return supabase

def write_data(supabase: sb.Client, schema: str, table: str, data: pd.DataFrame) -> any:
    """
    Write data to the database.
    """
    response = supabase.table(table).insert(data.to_dict(orient='records'), upsert=True).execute()
    return response

def read_data(supabase: sb.Client, schema: str, table: str, filter_column :str=None, filter_value :any=None) -> pd.DataFrame:
    """
    Read data from the database.
    """
    limit_value = 1000
    range_start = 0
    return_df : pd.DataFrame = pd.DataFrame()
    while True:
        range_end = range_start + limit_value-1
        if filter_column is None:
            response = (
                supabase
                .table(table)
                .select("*")
                .range(range_start, range_end)
                .execute()
                )
        else:
            response = (
                supabase
                .schema(schema)
                .table(table)
                .select("*")
                .range(range_start, range_end)
                .eq(filter_column, filter_value)
                .execute()
                )
        return_df = pd.concat([return_df, pd.DataFrame(response.data)], ignore_index=True)
        check_length = len(return_df)
        # if we're below the request size, there is no more data available, so we're done
        if len(response.data) < limit_value:
            break
        # Not done yet, set the range for the next page
        range_start += limit_value
        # We'll put in a hard limit to keep from runaway queries
        if range_start > 10000:
            break
        # yield response
    
    return return_df
