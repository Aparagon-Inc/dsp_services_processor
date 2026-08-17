import requests as rq
import json
import datetime as dt
from enum import Enum
import uuid
import inspect
#import jsonpickle
import pandas as pd
import urllib.parse as up
import logging
import boto3
import utils.aws.key_master as km
from typing import Tuple
import wsm

logger = logging.getLogger()
logger.setLevel("INFO")

AD_API_BASE_URL = "https://advertising-api.amazon.com"


# Main entrypoint for initiating this workflow
def request_delivery_data_report(dsp_account_id: str, start_date: dt.date, end_date: dt.date):
    # Get workflow id as name of this function
    workflow_id = inspect.getframeinfo(inspect.currentframe()).function
    initial_function_name = request_report.__name__
    module = inspect.getmodule(inspect.currentframe())
    # initial data needed for this workflow
    workflow_data = {
        "start_date": start_date.strftime("%Y-%m-%d"),
        "end_date": end_date.strftime("%Y-%m-%d"),
        "dsp_account_id": dsp_account_id
    }
    # Create new WorkflowStepState
    state = wsm.WorkflowStepState(workflow_id, module, initial_function_name, workflow_data)
    # Process the intial step
    success, done, message = wsm.process_step(state)
    # Return the result
    return success, done, state


# define the steps of the workflow state machine


# adapter for send_request
def request_report(state: wsm.WorkflowStepState) -> Tuple[bool, bool, str]:
    """
    Request a delivery report from the DSP.
    """
    # get the data from the state
    dsp_account_id = state.get("dsp_account_id")
    start_date = state.get("start_date")
    end_date = state.get("end_date")
    # request the report from the DSP
    success, message = send_request(dsp_account_id, start_date, end_date)
    # return the result
    done = False
    next_function_name = check_status.__name__
    return success, done, next_function_name, message


# adapter for get_report_status
def check_status(state: wsm.WorkflowStepState) -> Tuple[bool, bool, str, int, dict]:
    """
    Download the delivery report from the DSP.
    """
    # get the data from the state
    dsp_account_id = state.get("dsp_account_id")
    report_id = state.get("report_id")
    # download the report from the DSP
    success, message = get_report_status(dsp_account_id, report_id)
    # return the result
    done = False
    if success:
        next_function_name = download_report.__name__
        delay = 0
    return success, done, next_function_name, delay, message

# adapter for get_report_from_server
def download_report(state: wsm.WorkflowStepState) -> Tuple[bool, bool, str]:
    """
    Process the delivery report from the DSP.
    """
    # get the data from the state
    dsp_account_id = state.get("dsp_account_id")
    report_id = state.get("report_id")
    # process the report from the DSP
    success, message = get_report_from_server(dsp_account_id, report_id)
    # return the result
    done = True
    next_function_name = ""
    return success, done, next_function_name, message


#
# Amazon function-specific code
#
def send_request(dsp_account_id: str, start_date: dt.date, end_date: dt.date) -> tuple[bool, str]:
    """
    Request a delivery report from the DSP.
    """
    # convert dates to strings
    start_date_str = start_date.strftime("%Y-%m-%d")
    end_date_str = end_date.strftime("%Y-%m-%d")

    # get the access token
    client_id, access_token = get_access_token()
    # set up the request
    url = AD_API_BASE_URL + f"/accounts/{dsp_account_id}/dsp/reports"
    headers = {
        'Amazon-Advertising-API-ClientId': client_id,
        'Authorization': 'Bearer ' + access_token,
        # 'Content-Type': 'application/json',
        'Accept': 'application/vnd.dspcreatereports.v3+json'
    }
    body = {
        "dimensions": [
            "ORDER",
            "LINE_ITEM",
            "CREATIVE"
        ],
        "endDate": end_date_str,
        "metrics": [
            "totalCost",
            "impressions",
            "viewableImpressions",
            "measurableImpressions",
            "measurableRate",
            "viewabilityRate",
            "clickThroughs",
            "eCPM",
            "CTR",
            "eCPC"
        ],
        "startDate": start_date_str,
        "timeUnit": "SUMMARY",
        "type": "CAMPAIGN"
    }
    # send the request
    response = rq.post(url, headers=headers, json=body)

    logger.info("Response content: " + str(response.content))
    logger.info("Response status code: " + str(response.status_code))
    logger.info("Response headers: " + str(response.headers))

    report_info = json.loads(response.content)
    report_id = report_info.get("reportId")
    report_status = report_info.get("status")
    report_status_details = report_info.get("statusDetails")

    # check the response
    if response.status_code == 202:
        return True, response.text
    else:
        return False, response.text


def get_access_token() -> tuple[str, str]:
    """
    returns the client_id and the access_token
    """
    # get client_id, client_secret and refresh tokens from secrets manager
    client_secrets = km.get_secret_keys()
    client_id = client_secrets.get("amc_client_id")
    client_secret = client_secrets.get("amc_client_secret")
    refresh_token = client_secrets.get("amc_refresh_token")
    # Get the new access_token
    access_token = km.get_access_token(client_id, client_secret, refresh_token)
    # print(f"Access token: {access_token}")
    return client_id, access_token
    

def get_report_status(report_id: str, dsp_account_id: str, iteration: int) -> tuple[bool, pd.DataFrame | None]:

    client_id, access_token = get_access_token()
    endpoint = f"/accounts/{dsp_account_id}/dsp/reports/{report_id}"
    headers = {"Amazon-Advertising-API-ClientId": client_id,
               "Content-Type": "application/json",
               "Authorization": f"Bearer {access_token}",
               "Accept": "application/vnd.dspgetreports.v3+json"}
    payload = {}
    url = f"{AD_API_BASE_URL}{endpoint}"
    # print(f"url: {url}")
    # print(f"headers: {headers}")
    response_content = {}
    status = 'unknown'
    is_completed = False
    response = rq.get(url, headers=headers, data=payload)
    try:
        if response.status_code != 200:
            status = f"HTTP Error: {response_content}"
            return status
        response_content = response.json()
        # logger.info("Response content: " + str(response_content))
        response_report_id = response_content.get("reportId")
        report_type = response_content.get("type")
        format = response_content.get("format")
        status = response_content.get("status")
        status_details = response_content.get("statusDetails")
        location_url = response_content.get("location")
        expiration = response_content.get("expiration")

        if status == "SUCCESS":
            results_df = get_report_from_server(location_url)
            is_completed = True
            # notify_report_data_aggregator()
            return is_completed, results_df
        elif status == "IN_PROGRESS":
            status = f"Report generation in progress. Status: {response_content}"
            # retrigger the upload monitor
            next_iteration = iteration + 1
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
            # response = sqs_client.send_message(
            #     QueueUrl=queue_url,
            #     MessageBody=sqs_message
            # )
            # logger.info("sqs response: " + str(response))
            status = f'retriggering iteration {next_iteration}'
            is_completed = False
            return is_completed, None
        else:   # status == "FAILED":
            status = f"Unrecognized response: {response_content}"
            return is_completed, None

    except Exception as e:
        status = f"Exception: {e}"
        return is_completed, None
    finally:
        return is_completed, results_df if is_completed else None


def get_report_from_server(server_url: str) -> pd.DataFrame:
    """
    Fetches a report from a server using a GET request.

    This function sends a GET request to the specified server URL with the given report name
    as a parameter. It then processes the response and returns the report data.

    Args:
        server_url (str): The base URL of the server.

    Returns:
        DataFrame: The report data as a dataframe.

    Raises:
        ValueError: If the server_url is empty.
        requests.RequestException: If there's an error with the HTTP request.
        json.JSONDecodeError: If the server's response is not valid JSON.
        KeyError: If the server's response doesn't contain the expected data structure.
    """
    if not server_url:
        raise ValueError("Server URL must not be empty.")

    # split parameters out from the url
    base_server_url = server_url.split('?')[0]
    # split the individual parameters
    parameters = server_url.split('?')[-1].split('&')
    # create a dictionary of parameters
    params = {}
    for parameter in parameters:
        key, value = parameter.split('=')
        params[key] = up.unquote(value)

    try:
        response = rq.get(url=base_server_url, params=params, timeout=30)
        response.raise_for_status()  # Raises an HTTPError for bad responses

        data = response.json()
        # convert the array of dictionaries to a dataframe
        report_df = pd.DataFrame(data)
        return report_df
    
    except rq.RequestException as e:
        raise rq.RequestException(f"Error fetching report: {str(e)}")
    except json.JSONDecodeError:
        raise json.JSONDecodeError("Server response is not valid JSON", response.text, 0)
    

if __name__ == "__main__":
    # Example usage
    # server_url = "https://corvo-reports.s3.amazonaws.com/DSP_API/2025-12-16/b4cd93ca-4d29-2026-77fb-e166dc4230b6/campaign-report-590853860703138448.json?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Date=20251216T143337Z&X-Amz-SignedHeaders=host&X-Amz-Expires=3600&X-Amz-Credential=AKIAY2R3XYZC64T75QEZ%2F20251216%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Signature=dcf0a01282d80c82ae587ae9afb989f21b77112c1fe3f8b8d0a304f77297c1c5"

    # report_id = 'c4cd99ae-e150-a3aa-93cd-df8e9351567f'

    dsp_account_id = '590853860703138448'   # Fescue and Dunes
    start_date = dt.date(2025, 11, 7)
    end_date = dt.date(2025, 11, 24)

    # request the report
    response = request_delivery_data_report(dsp_account_id, start_date, end_date)


    is_complete, report_data = send_request(dsp_account_id, start_date, end_date) 
    report_info = json.loads(report_data)
    report_id = report_info.get("reportId")

    try:
        is_complete, report_data = get_report_status(report_id, dsp_account_id, 1)
        # get_report_from_server(server_url)
        if is_complete:
            print("Report Data:")
            print(report_data)
        else:
            print("Report generation is not complete.")

    except Exception as e:
        print("Error:", str(e))