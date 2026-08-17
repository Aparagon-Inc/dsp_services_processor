import inspect
import json
import logging
import requests as rq
import os
from typing import Tuple
import utils.aws.key_master as km
import utils.aws.s3 as s3u
import utils.wkf_util as wkf_util

logger = logging.getLogger()
logger.setLevel("INFO")

AD_API_BASE_URL = "https://advertising-api.amazon.com"


################################################################################
### Main entrypoint for initiating this workflow
# This function sets up the workflow and calls the first workflow step.
################################################################################
def publish_dsp_creative(advertiser_id: str,
                         s3_bucket: str,
                         s3_key: str) -> Tuple[bool, bool, wkf_util.WorkflowStepState]:
    workflow_data = {
        "advertiser_id": advertiser_id,
        "s3_bucket": s3_bucket,
        "s3_key": s3_key,
    }
    initial_function_name = submit_creative.__name__

    workflow_id = inspect.getframeinfo(inspect.currentframe()).function
    module = inspect.getmodule(inspect.currentframe())
    module_name = module.__name__
    state = wkf_util.init_state(
        workflow_id=workflow_id,
        module_name=module_name,
        function_name=initial_function_name,
        workflow_data=workflow_data)
    success, done, state = wkf_util.process_step(state)
    return success, done, state


################################################################################
# Workflow steps
################################################################################

def submit_creative(state: wkf_util.WorkflowStepState) -> Tuple[bool, bool, str, int, dict]:
    """
    Upload the graphic file from S3 and submit it to the DSP creatives endpoint.
    """
    logger.info(f"workflow step: {inspect.getframeinfo(inspect.currentframe()).function}")
    workflow_data = state.get('workflow_data')
    advertiser_id = workflow_data.get("advertiser_id")
    s3_bucket = workflow_data.get("s3_bucket")
    s3_key = workflow_data.get("s3_key")

    success, creative_id = send_creative(advertiser_id, s3_bucket, s3_key)
    if success:
        workflow_data["creative_id"] = creative_id
        done = False
        next_function_name = check_status.__name__
        delay = 2
    else:
        done = True
        next_function_name = ""
        delay = 0
    return success, done, next_function_name, delay, workflow_data


def check_status(state: wkf_util.WorkflowStepState) -> Tuple[bool, bool, str, int, dict]:
    """
    Poll the DSP creatives endpoint until the creative is processed or fails.
    """
    logger.info(f"workflow step: {inspect.getframeinfo(inspect.currentframe()).function}")
    workflow_data = state.get('workflow_data')
    creative_id = workflow_data.get("creative_id")

    is_completed, status = get_creative_status(creative_id)
    workflow_data["status"] = status

    if status == "ACTIVE":
        success = True
        done = False
        next_function_name = confirm_creative.__name__
        delay = 0
    elif status == "IN_MODERATION":
        success = True
        done = False
        next_function_name = check_status.__name__
        delay = 5
    else:
        success = False
        done = True
        next_function_name = ""
        delay = 0
    return success, done, next_function_name, delay, workflow_data


def confirm_creative(state: wkf_util.WorkflowStepState) -> Tuple[bool, bool, str, int, dict]:
    """
    Log and confirm the creative is live on the DSP.
    """
    logger.info(f"workflow step: {inspect.getframeinfo(inspect.currentframe()).function}")
    workflow_data = state.get('workflow_data')
    creative_id = workflow_data.get("creative_id")
    logger.info(f"Creative {creative_id} successfully published to DSP.")
    return True, True, "", 0, workflow_data


################################################################################
# DSP API support functions
################################################################################

def send_creative(advertiser_id: str, s3_bucket: str, s3_key: str) -> Tuple[bool, str]:
    """
    Download the graphic file from S3 and POST it to the DSP creatives endpoint.

    Returns:
        tuple[bool, str]: success, creative_id
    """
    s3c = s3u.S3Client()
    file_bytes = s3c.get_file(bucket=s3_bucket, key=s3_key)
    file_name = s3_key.split('/')[-1]

    client_id, access_token = get_access_token()
    aparagon_dsp_account_id = os.environ.get('APARAGON_DSP_ACCOUNT_ID')
    url = AD_API_BASE_URL + f"/accounts/{aparagon_dsp_account_id}/dsp/creatives"
    headers = {
        'Amazon-Advertising-API-ClientId': client_id,
        'Authorization': 'Bearer ' + access_token,
        'Accept': 'application/vnd.dspcreatecreatives.v1+json'
    }
    body = {
        "advertiserId": advertiser_id,
        "name": file_name,
        "creativeAssets": [
            {
                "assetType": "IMAGE",
                "fileName": file_name,
                "fileData": file_bytes.hex()
            }
        ]
    }
    response = rq.post(url, headers=headers, json=body)
    logger.info("Response status code: " + str(response.status_code))
    logger.info("Response content: " + str(response.content))

    if response.status_code in (200, 201, 202):
        creative_id = response.json().get("creativeId")
        return True, creative_id
    else:
        return False, response.text


def get_creative_status(creative_id: str) -> Tuple[bool, str]:
    """
    Poll the DSP creatives endpoint for the status of a submitted creative.

    Returns:
        tuple[bool, str]: is_completed, status
    """
    client_id, access_token = get_access_token()
    aparagon_dsp_account_id = os.environ.get('APARAGON_DSP_ACCOUNT_ID')
    url = AD_API_BASE_URL + f"/accounts/{aparagon_dsp_account_id}/dsp/creatives/{creative_id}"
    headers = {
        'Amazon-Advertising-API-ClientId': client_id,
        'Authorization': 'Bearer ' + access_token,
        'Accept': 'application/vnd.dspgetcreatives.v1+json'
    }
    is_completed = False
    status = 'unknown'
    try:
        response = rq.get(url, headers=headers)
        if response.status_code != 200:
            is_completed = True
            status = f"HTTP Error: {response.status_code}"
            return is_completed, status
        response_content = response.json()
        logger.info("Response content: " + str(response_content))
        status = response_content.get("status", "unknown")
        if status in ("ACTIVE",):
            is_completed = True
        elif status == "IN_MODERATION":
            is_completed = False
        else:
            is_completed = True
    except Exception as e:
        status = f"Exception: {e}"
        is_completed = True
    finally:
        return is_completed, status


def get_access_token() -> tuple[str, str]:
    client_secrets = km.get_secret_keys()
    client_id = client_secrets.get("amc_client_id")
    client_secret = client_secrets.get("amc_client_secret")
    refresh_token = client_secrets.get("amc_refresh_token")
    access_token = km.get_access_token(client_id, client_secret, refresh_token)
    return client_id, access_token


################################################################################
# unit test code
if __name__ == "__main__":
    advertiser_id = "<advertiser_id>"
    s3_bucket = "aparagon-deployment-bucket"
    s3_key = "creatives/sample_banner.jpg"

    success, done, state = publish_dsp_creative(
        advertiser_id=advertiser_id,
        s3_bucket=s3_bucket,
        s3_key=s3_key
    )
    print(f"success={success}, done={done}")
    print(f"final state: {state}")
