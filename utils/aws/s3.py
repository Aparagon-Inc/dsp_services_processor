import boto3
from botocore.exceptions import ClientError
import os
import pandas as pd
import sqlite3
import tempfile
import logging

LOG_LEVEL = os.getenv('LOG_LEVEL', 'INFO')
logging.basicConfig(level=LOG_LEVEL)
logger = logging.getLogger(__name__)

class S3Client:
    def __init__(self):
        # access_key = os.environ.get('APARAGON_AWS_ACCESS_KEY_ID')
        # secret_key = os.environ.get('APARAGON_AWS_SECRET_ACCESS_KEY')
        region = os.environ.get('APARAGON_AWS_REGION')
        self.s3 = boto3.client(
            's3',
            # aws_access_key_id=access_key,
            # aws_secret_access_key=secret_key,
            region_name=region
        )

    def get_file(self, bucket, key):
        """Download the contents of a file from S3 as bytes."""
        try:
            response = self.s3.get_object(Bucket=bucket, Key=key)
            return response['Body'].read()
        except ClientError as e:
            logger.error(f"Error getting file from S3: {e}")
            raise

    def head_object(self, bucket, key):
        """Retrieve metadata of an object from S3 without downloading it."""
        try:
            response = self.s3.head_object(Bucket=bucket, Key=key)
            return response
        except ClientError as e:
            logger.error(f"Error getting head object from S3: {e}")
            raise

    def put_file(self, bucket, key, data, content_type=None):
        """
        Upload a file to S3. If data is None, upload an empty file.

        :param bucket: S3 bucket name
        :param key: S3 object key
        :param data: File data as bytes or a file-like object
        :param content_type: Optional content type for the file
        """
        try:
            extra_args = {}
            if content_type:
                extra_args['ContentType'] = content_type
            if data is None:
                data = b''  # Upload an empty file
            if hasattr(data, 'read'):
                self.s3.upload_fileobj(data, bucket, key, ExtraArgs=extra_args if extra_args else None)
            else:
                self.s3.put_object(Bucket=bucket, Key=key, Body=data, **extra_args)
        except ClientError as e:
            print(f"Error uploading file to S3: {e}")
            raise

    def download_file_into_table(self, bucket, key, temp_table_name, headers, local_database_path, chunk_size=1024*1024, deduplicate=True):
        """
        Streams a CSV file from S3 to a local temp file, loads it into a pandas DataFrame,
        deduplicates it, and writes it to a temp table in SQLite.
        :param bucket: S3 bucket name
        :param key: S3 object key
        :param db_path: Path to the SQLite database file
        :param temp_table_name: Name of the temporary table to create
        :param headers: List of column names for the DataFrame
        :param chunk_size: Number of bytes to read at a time (default 1MB)
        :param deduplicate: Whether to remove duplicate rows (default True)
        """
        try:
            # Step 1: Stream to temp file
            with tempfile.NamedTemporaryFile(delete=False, suffix='.csv') as tmp_file:
                response = self.s3.get_object(Bucket=bucket, Key=key)
                for chunk in response['Body'].iter_chunks(chunk_size=chunk_size):
                    if chunk:
                        tmp_file.write(chunk)
                temp_file_path = tmp_file.name

            # Step 2: Load into pandas
            df = pd.read_csv(temp_file_path, names=headers, header=0)
            original_count = len(df)
            
            # Step 3: Deduplicate if requested
            if deduplicate:
                df = df.drop_duplicates()
                duplicates_removed = original_count - len(df)
                print(f"Deduplication: {duplicates_removed} duplicate rows removed from {original_count} total rows")
            
            # Step 4: Write to SQLite
            with sqlite3.connect(local_database_path) as conn:
                df.to_sql(temp_table_name, conn, if_exists='replace', index=False)

            # Clean up temp file
            os.remove(temp_file_path)
            print(f"File loaded into temp table: {temp_table_name} with {len(df)} rows")
            return duplicates_removed
        except Exception as e:
            print(f"Error loading file from S3 into temp table: {e}")
            raise

    def check_if_file_exists(self, bucket, key):
        """Check if a file exists in S3."""
        logger.debug(f'Checking if file exists: {bucket}/{key}')
        try:
            file_metadata = self.head_object(bucket, key)
            logger.debug(f'File exists: {bucket}/{key}')
            return file_metadata
        except ClientError as e:
            return None
        

    def create_file(self, bucket, key, data=None):
        logger.debug(f'Creating file: {bucket}/{key}')
        self.put_file(bucket, key, data)
