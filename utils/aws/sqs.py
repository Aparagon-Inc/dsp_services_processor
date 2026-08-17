import boto3
import os
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class SqsClient:
    def __init__(self):
        region = os.environ.get('APARAGON_AWS_REGION')
        self.sqs = boto3.client('sqs', region_name=region)
        
    def delete_message(self, queue_url, receipt_handle):
        self.sqs.delete_message(
            QueueUrl=queue_url,
            ReceiptHandle=receipt_handle
        )

    def clear_sqs_message(self, receipt_handle):
        logger.info('Deleting message from SQS...')
        self.delete_message(queue_url=os.environ['AMC_INSIGHTS_WORKFLOW_QUEUE_URL'], receipt_handle=receipt_handle)
        logger.info('Message deleted from SQS')
        return True

    def send_message(self, message_body, queue_url, delay: int = 0):
        logger.info('Sending message to SQS...')
        response = self.sqs.send_message(
            QueueUrl=queue_url,
            MessageBody=message_body,
            DelaySeconds=delay
        )
        logger.info('Message sent to SQS')
        return response
