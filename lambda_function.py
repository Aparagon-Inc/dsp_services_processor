import os
from typing import TypedDict, Optional
import pandas as pd
import json
import dotenv
import urllib as url
import logging
import requests as rq
import boto3
import supabase as sb
from utils.aws.sqs import SqsClient
import utils.aws.db_pg as dbpg
import utils.db_sb as dbsb


class HandlerReturn(TypedDict):
    statusCode: int
    body: Optional[str]
    error: Optional[str]


dotenv.load_dotenv()
logger = logging.getLogger()
logger.setLevel("INFO")


def lambda_handler(event, context) -> HandlerReturn:
    """
    Lambda function handler for processing SQS messages and EventBridge triggers.
    """
    logger.info("event: " + json.dumps(event, indent=2))
    try:
        
        # Expecting at least one record in the event
        records = event.get('Records', [])
        if len(records) == 0:
            logger.warning('No records found in event')
            return {
                'statusCode': 400,
                'body': json.dumps({
                    'message': 'No records to process',
                })
            }
        status = 'error'

        # Process the single record
        for record in records:
            pass
            if record.get('eventSource') == 'aws:sqs':
                event_info, df = process_sqs_message(record)
            # elif record.get('eventSource') == 'eventBridge:schedule':
            #     schedule_type = record.get('schedule', '')
            #     schedule_hour_utc = record.get('aggregationHourUtc', '')
            #     sequence_name = record.get('sequence_name', '')
            #     logger.info('eventbridge schedule: {0} - {1} execute sequence {2}'.format(schedule_type, str(schedule_hour_utc), sequence_name))
            #     status = process_sequence(schedule_type, schedule_hour_utc, sequence_name)
            # else:
            #     logger.error('Record is not from SQS: %s', record.get('eventSource'))
            #     raise Exception('Invalid event')
        return {
            'statusCode': 200,
            'body': json.dumps({
                'status': status,
            })
        } 

    except Exception as e:
        logger.error(f'Unexpected error: {str(e)}')
        return {
            'statusCode': 500,
            'body': json.dumps({
                'error': f'Internal server error: {str(e)}',
            })
        } 


def get_egress_ip_address():
    # get egress IP address
    logger.info('Testing egress IP address: ')
    ip = rq.get('https://api.ipify.org').text

    # check the results
    logger.info('    - IP address: %s', ip)
    return ip


def process_sqs_message(message):
    """
    Process the SQS message and return the result.
    """
    logger.info('Processing SQS message...')
    
    try:
        # Parse the SQS message body
        sqs_message_body = message.get('body', '{}')
        event_info = json.loads(sqs_message_body)
        logger.info(event_info)

        ip = get_egress_ip_address()
        logger.info('    - IP address: %s', ip)
        status = 'success'

        if status == 'success':
            return {
                'statusCode': 200,
                'body': json.dumps({
                    'message': 'No records to process',
                })
            }
        else:
            return {
                'statusCode': 400,
                'body': json.dumps({
                    'error': 'unprocessed sqs message',
                })
            }
       
    except Exception as e:
        logger.error(f'Unexpected error: {str(e)}')
        return {
            'statusCode': 500,
            'body': json.dumps({
                'error': f'Internal server error: {str(e)}',
            })
        }


if __name__ == "__main__":

    ip = get_egress_ip_address()
    print(ip)

    # Test the lambda_handler function
    test_event = {
        "Records": [
            {
                "messageId": "12345",
                "receiptHandle": "MessageReceiptHandle",
                "body": "{\"Records\":[{\"eventVersion\":\"2.1\",\"eventSource\":\"aws:s3\",\"awsRegion\":\"us-east-1\",\"eventTime\":\"2025-11-24T20:21:24.900Z\",\"eventName\":\"ObjectCreated:Copy\",\"userIdentity\":{\"principalId\":\"AWS:AROA3Z6LXLQAYHIWCZFPA:DataDistribution\"},\"requestParameters\":{\"sourceIPAddress\":\"34.224.218.59\"},\"responseElements\":{\"x-amz-request-id\":\"AY4ZARC9W4WN5ZYQ\",\"x-amz-id-2\":\"rtmprWOIAjbYk/oWqKVWomWPURzQC5fSDZKkSrvN86oliH6ke1bUtjlomcrTr6DK6KlF5srAEFFlCo7Ezu4FC0kPsDDdMQ3Rbz3Z6N0YSNI=\"},\"s3\":{\"s3SchemaVersion\":\"1.0\",\"configurationId\":\"Workflow-processing-notification\",\"bucket\":{\"name\":\"amc-aparagonfescueanddunesus-quc3rp5d\",\"ownerIdentity\":{\"principalId\":\"A15MTDV502MYI6\"},\"arn\":\"arn:aws:s3:::amc-aparagonfescueanddunesus-quc3rp5d\"},\"object\":{\"key\":\"workflow=amc_reach_l1_agg4_dy/schedule=adhoc/2025-11-28T17:19:19.796Z-amc_reach_l1_agg4_dy.csv\",\"size\":6255,\"eTag\":\"9d8af5e04062055948085ddb7826c8f5\",\"sequencer\":\"006924BE44CD7DE188\"}}}]}",
                "attributes": {
                    "ApproximateReceiveCount": "1",
                    "SentTimestamp": "1523232000000",
                    "SenderId": "9876",
                    "ApproximateFirstReceiveTimestamp": "1523232000001"
                },
                "messageAttributes": {},
                "md5OfBody": "fmasodfmalksdfdsfds",
                "eventSource": "aws:sqs",
                "eventSourceARN": "XXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX",
                "awsRegion": "us-east-1"
            }
        ]
    }

    dsp_account_id = '590853860703138448'   # Fescue and Dunes
    # request the report from the DSP


    # set up for the first status check and download once done
    report_id = 'XXXXXXXXXXXXXXXXXX'

    next_iteration = 1
    # create SQS message
    message = {
        'reportId': report_id,
        'dspAccountId': dsp_account_id,
        'iteration': next_iteration
    }
    sqs_message = str(message)
    # logger.info("retriggering: " + sqs_message)
    # put message in SQS
    sqs_client = boto3.client('sqs')
    queue_url = 'https://sqs.us-east-1.amazonaws.com/211125656967/upload_monitor_queue'
    response = sqs_client.send_message(
        QueueUrl=queue_url,
        MessageBody=sqs_message
    )
    lambda_handler(test_event, None)
