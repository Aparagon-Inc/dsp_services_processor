import json
import logging
import requests
import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger()
logger.setLevel("INFO")

# connect client at start
s3_client = boto3.client('s3')


def get_secret_keys():

    secret_name = "aads_api_access"
    region_name = "us-east-1"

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
        secret = get_secret_value_response['SecretString']
        return json.loads(secret)
    except ClientError as e:
        # For a list of exceptions thrown, see
        # https://docs.aws.amazon.com/secretsmanager/latest/apireference/API_GetSecretValue.html
        raise e


def get_access_token(client_id, client_secret, refresh_token):
        URL = "https://api.amazon.com/auth/o2/token"
        data = {
                "grant_type": "refresh_token",
                "redirect_uri": "https://amazon.com",
                "client_id": client_id,
                "client_secret": client_secret,
                "refresh_token": refresh_token
        }

        response = requests.post(URL, data=json.dumps(data))
        response_content = response.json()
        # print(f"Response content: {response_content}")
        return response_content.get("access_token")

