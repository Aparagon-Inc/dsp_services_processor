import datetime as dt
import inspect
import json
import logging
import requests as rq
import os
from typing import Tuple, List, Any
import uuid
from xml.sax.saxutils import escape, unescape
import pandas as pd
import urllib.parse as up
import utils.aws.key_master as km
import utils.wkf_util as wkf_util
import utils.aws.db_pg as dbpg
import utils.db_sb as dbsb
# import sequence_processor as sp

logger = logging.getLogger()
logger.setLevel("INFO")

AD_API_BASE_URL = "https://advertising-api.amazon.com"

################################################################################
### Main entrypoint for initiating this workflow
# This function sets up the workflow and calls the first workflow step.
################################################################################
def request_template_workflow(parameter_1: Any,
    parameter_2: Any, **kwargs) -> Tuple[
                                      bool, bool, wkf_util.WorkflowStepState]:
    invocation_id = str(uuid.uuid4())
    ### This is the workflow-specific code ###
    # initial data needed for this workflow
    if len(dsp_account_ids) == 0:
        logger.info('Gathering active advertiser IDs')
        advertiserids, _, _ = get_active_advertiser_list()
        if len(advertiserids) == 0:
            return {
                'statusCode': 201,
                'body': json.dumps({
                    'message': 'No advertiser IDs active',
                })
            }
    if lookback_days is None:
        lookback_days = 2
    if start_date is None:
        start_date = (dt.date.today() - dt.timedelta(days=lookback_days)).isoformat()
    if end_date is None:
        end_date = start_date


    workflow_data = {
        "start_date": dt.datetime.fromisoformat(start_date).strftime("%Y-%m-%d"),
        "end_date": dt.datetime.fromisoformat(end_date).strftime("%Y-%m-%d"),
        "dsp_account_ids": advertiserids
    }
    # identify the first workflow step to be executed
    initial_function_name = request_report.__name__

    ### This is the generic workflow setup code ###
    # Get workflow id as name of this function
    workflow_id = inspect.getframeinfo(inspect.currentframe()).function
    module = inspect.getmodule(inspect.currentframe())
    module_name = module.__name__
    # Create new WorkflowStepState
    state = wkf_util.init_state(
        workflow_id=workflow_id,
        module_name=module_name,
        function_name=initial_function_name,
        workflow_data=workflow_data)
    # Process the intitial step
    success, done, state = wkf_util.process_step(state)
    # Return the result
    return success, done, state


################################################################################
# This section defines the steps of the workflow state machine
# The code for the steps is lightweight, with the called functions handling
#  the specific details, and being the functions that can easily be unit tested.
# ALL STEPS MUST RESIDE WITHIN THE INITIATING MODULE.
#  Each step returns:
#    success, done, next_function_name, delay, updated workflow_data
################################################################################


# adapter for send_request
def request_report(state: wkf_util.WorkflowStepState) -> Tuple[
        bool, bool, str, int, dict]:
    """
    Request a delivery report from the DSP.

        returns:
        success, done, next_function_name, delay, updated_data
    """
    logger.info(f"workflow step: {inspect.getframeinfo(inspect.currentframe()).function}")
    # get the data from the state
    workflow_data = state.get('workflow_data')
    dsp_account_ids = workflow_data.get("dsp_account_ids")
    start_date = dt.date.fromisoformat(workflow_data.get("start_date"))
    end_date = dt.date.fromisoformat(workflow_data.get("end_date"))
    # request the report from the DSP
    success, report_info = send_request(dsp_account_ids, start_date, end_date)
    if success:
        # Update the workflow_data
        report_id = report_info.get("reportId")
        # report_status = report_info.get("status")
        # report_status_details = report_info.get("statusDetails")
        workflow_data["report_id"] = report_id
        done = False
        next_function_name = check_status.__name__
        delay = 2   # wait 2 seconds
    else:
        # in error; Discontinue workflow
        done = True
        next_function_name = ""
        delay = 0
    return success, done, next_function_name, delay, workflow_data


# adapter for get_report_status
def check_status(state: wkf_util.WorkflowStepState) -> Tuple[
        bool, bool, str, int, dict]:
    """
    Check for completion or error.
    """
    logger.info(f"workflow step: {inspect.getframeinfo(inspect.currentframe()).function}")
    # get the data from the state
    workflow_data = state.get('workflow_data')
    # dsp_account_ids = workflow_data.get("dsp_account_ids")
    report_id = workflow_data.get("report_id")
    # download the report from the DSP
    is_completed, status, location_url = get_report_status(report_id)
    # Update the workflow_data
    workflow_data["status"] = status
    # return the result
    if status == "SUCCESS":
        # report ready; retrieve results
        success = True
        done = False
        workflow_data["location_url"] = location_url
        next_function_name = retrieve_results.__name__
        delay = 0
    elif status == "IN_PROGRESS":
        # still waiting; keep checking
        success = True
        done = False
        next_function_name = check_status.__name__
        delay = 2
    else:
        # in error; Discontinue workflow
        success = False
        done = True
        next_function_name = ""
        delay = 0
    return success, done, next_function_name, delay, workflow_data


# adapter for get_report_from_server
def retrieve_results(state: wkf_util.WorkflowStepState) -> Tuple[
        bool, bool, str, int, dict]:
    """
    Retrieve the results from the DSP to a temp table.
    """
    logger.info(f"workflow step: {inspect.getframeinfo(inspect.currentframe()).function}")
    # get the data from the state
    workflow_data = state.get("workflow_data")
    location_url = workflow_data["location_url"]
    # process the report from the DSP
    success, report_df = get_report_from_server(location_url)
    if success:
        # get the environment variable for the temp table name
        temp_table = os.environ.get("DELIVERY_DATA_TEMP_TABLE")
        # TODO: put schema in env
        success = write_data_to_db(report_df, temp_table, "isl")
        # return the result
        done = False
        next_function_name = process_results.__name__
        delay = 0
    else:
        success = True
        done = True
        next_function_name = ""
        delay = 0
    return success, done, next_function_name, delay, workflow_data


# workflow step to process the data
def process_results(state: wkf_util.WorkflowStepState) -> Tuple[
        bool, bool, str, int, dict]:
    """
    Retrieve the results from the DSP to a temp table.
    """
    logger.info(f"workflow step: {inspect.getframeinfo(inspect.currentframe()).function}")
    # get the data from the state
    workflow_data = state.get("workflow_data")
    # execute the data processing sequence
    sequence_name = os.environ.get("DELIVERY_DATA_PROCESSING_SEQUENCE_NAME")
    schedule_type = "workflow"
    schedule_hour_utc = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    #status = sp.process_sequence(schedule_type, schedule_hour_utc, sequence_name)
    #logger.info(f"Sequence {sequence_name} returned: {status}")
    # return the result
    success = True
    done = True
    next_function_name = ""
    delay = 0
    return success, done, next_function_name, delay, workflow_data



################################################################################
# Amazon function-specific code
# These are the support functions that are used in the workflow steps
# They can be tested individually outside of the workflow steps
################################################################################

def send_request(dsp_account_ids: List[str],
                 start_date: dt.date,
                 end_date: dt.date) -> tuple[bool, str]:
    """
    Send a request to the DSP to get a delivery report
    This uses the specificaiton for the DSP reports (Version 3),
     as listed under Older versions in the API reference

        Parameters:
            dsp_account_ids (List[str]): the account numbers of the advertisers for the report
            start_date (datetime.date): starting date of the report
            end_date (datetime.date): last day of the report

        Returns:
            tuple[bool, str]: success, 
    """
    # convert dates to strings
    start_date_str = start_date.strftime("%Y-%m-%d")
    end_date_str = end_date.strftime("%Y-%m-%d")

    # get the access token
    client_id, access_token = get_access_token()
    # set up the request
    aparagon_dsp_account_id = os.environ.get('APARAGON_DSP_ACCOUNT_ID')
    url = AD_API_BASE_URL + f"/accounts/{aparagon_dsp_account_id}/dsp/reports"
    headers = {
        'Amazon-Advertising-API-ClientId': client_id,
        'Authorization': 'Bearer ' + access_token,
        # 'Content-Type': 'application/json',
        'Accept': 'application/vnd.dspcreatereports.v3+json'
    }
    body = {
        "advertiserIds": dsp_account_ids,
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

    # check the response
    if response.status_code == 202:
        return True, report_info
    else:
        return False, response.text


def get_report_status(report_id: str) -> tuple[
        bool, str, str | None]:
    """ get the report status and results from the DSP
    
        Parameters:
            report_id (str): the report id
            dsp_account_id (str): the dsp account id

        Returns:
            tuple[bool, str, pd.DataFrame | None]: is_completed,
                        the status of the report,
                        and the results if the report is completed
        """
    client_id, access_token = get_access_token()
    aparagon_dsp_account_id = os.environ.get('APARAGON_DSP_ACCOUNT_ID')
    endpoint = f"/accounts/{aparagon_dsp_account_id}/dsp/reports/{report_id}"
    headers = {"Amazon-Advertising-API-ClientId": client_id,
               "Content-Type": "application/json",
               "Authorization": f"Bearer {access_token}",
               "Accept": "application/vnd.dspgetreports.v3+json"}
    payload = {}
    url = f"{AD_API_BASE_URL}{endpoint}"
    response_content = {}
    status = 'unknown'
    is_completed = False
    location_url = None
    response = rq.get(url, headers=headers, data=payload)
    try:
        if response.status_code != 200:
            is_completed = True
            status = f"HTTP Error: {response_content}"
            return is_completed, status, location_url
        
        response_content = response.json()
        logger.info("Response content: " + str(response_content))
        response_report_id = response_content.get("reportId")
        report_type = response_content.get("type")
        format = response_content.get("format")
        status = response_content.get("status")
        status_details = response_content.get("statusDetails")
        location_url = response_content.get("location", "")
        expiration = response_content.get("expiration", "")

        if status == "SUCCESS":
            # results_df = get_report_from_server(location_url)
            is_completed = False
            # notify_report_data_aggregator()
            # return is_completed, status, location_url
        elif status == "IN_PROGRESS":
            logger.info(f"Report {report_id} generation in progress.")
            is_completed = False
        else:   # status == "FAILED":
            status = f"Unrecognized response: {response_content}"
            is_completed = True

    except Exception as e:
        status = f"Exception: {e}"
        is_completed = True
        return is_completed, status, None
    finally:
        return is_completed, status, location_url


def get_report_from_server(server_url: str) -> Tuple[bool, pd.DataFrame]:
    """
    Fetches a report from a server using a GET request.

    This function sends a GET request to the specified server URL with the
        given report name
    as a parameter. It then processes the response and returns the report data.

    Args:
        server_url (str): The base URL of the server.

    Returns:
        DataFrame: The report data as a dataframe.

    Raises:
        ValueError: If the server_url is empty.
        requests.RequestException: If there's an error with the HTTP request.
        json.JSONDecodeError: If the server's response is not valid JSON.
        KeyError: If the server's response doesn't contain the expected data
         structure.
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
        rows = len(report_df)
        logger.info(f"Returned {rows} rows")
        if rows > 0:
            # add timestamp as column in dataframe
            report_df['load_timestamp'] = dt.datetime.now(dt.timezone.utc)
            success = True
        else:
            # discontinue the workflow
            success = False
        return success, report_df
    
    except rq.RequestException as e:
        raise rq.RequestException(f"Error fetching report: {str(e)}")
    except json.JSONDecodeError:
        raise json.JSONDecodeError("Server response is not valid JSON",
                                    response.text, 0)

def get_active_advertiser_list(active_advertiser_function: str='fn_active_advertisers', schema: str='isl', lookback_days: int=3) -> Tuple[ List[str], str, str]:
    """
    Returns a list of active advertisers from the supabase database.
    """
    # Collect the advertiser IDs that have been active in the last 3 days
    interval_end = dt.date.today().isoformat()
    interval_start = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=lookback_days)).strftime("%Y-%m-%d")
    client = dbsb.get_client(schema)
    response = dbsb.call_function(client, active_advertiser_function, args={'interval_start': interval_start, 'interval_end': interval_end})
    advertiserIds = []
    for element in response.data:
        print(element['advertiserid'])
        advertiserIds.append(element['advertiserid'])
    return advertiserIds, interval_start, interval_end


def write_data_to_db(df: pd.DataFrame, table_name: str, schema_name: str):
    # replace the data in the table
    dbpg.write_data(df, table_name, schema_name, exists_action=1)
    success = True
    return success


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


################################################################################
# unit test code
if __name__ == "__main__":
    # Example usage
    # server_url = "https://corvo-reports.s3.amazonaws.com/DSP_API/2025-12-16/b4cd93ca-4d29-2026-77fb-e166dc4230b6/campaign-report-590853860703138448.json?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Date=20251216T143337Z&X-Amz-SignedHeaders=host&X-Amz-Expires=3600&X-Amz-Credential=AKIAY2R3XYZC64T75QEZ%2F20251216%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Signature=dcf0a01282d80c82ae587ae9afb989f21b77112c1fe3f8b8d0a304f77297c1c5"

    # report_id = 'c4cd99ae-e150-a3aa-93cd-df8e9351567f'

    #request_delivery_data_report(dsp_account_ids=[], start_date=None, end_date=None, lookback_days=2)
    exit()

    row = {'object_name': 'fn_active_advertisers', 'schema': 'isl'}
    client = dbsb.get_client(row['schema'])
    response = dbsb.call_function(client, row['object_name'], args={'interval_start': '2026-03-13', 'interval_end': '2026-03-16'})
    logger.info('    - response from AMP: %s', response)
    advertiser_ids, interval_start, interval_end = get_active_advertiser_list()
    pass
    exit()


    dsp_account_id = '590853860703138448'   # Fescue and Dunes
    dsp_account_ids = ["590853860703138448", "589689915451193027", "580705495533620696"]
    start_date = dt.date(2025, 11, 7)
    end_date = dt.date(2025, 11, 24)

    # module = inspect.getmodule(inspect.currentframe())
    # tester = getattr(module, 'request_delivery_data_report')

    # request the report
    response = request_delivery_data_report(dsp_account_ids, start_date, end_date)


    is_complete, report_data = send_request(dsp_account_ids, start_date, end_date) 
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