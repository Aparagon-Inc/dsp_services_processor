import datetime as dt
import inspect
import json
import logging
import traceback
import typing
import os
import sys
import uuid
import boto3
import utils.aws.key_master as km
import utils.aws.sqs as sqs

logger = logging.getLogger()
logger.setLevel("INFO")


# define type for workflow state data set
class WorkflowStepState(typing.TypedDict):
    instance_id: str
    workflow_id: str
    creation_timestamp: dt.datetime
    function_name: str
    module_name: str
    total_steps: int
    workflow_data: dict

def init_state(workflow_id: str, module_name: str,function_name: str,  workflow_data: dict) -> WorkflowStepState:
        return WorkflowStepState(
            instance_id=uuid.uuid4().hex,
            workflow_id=workflow_id,
            creation_timestamp=dt.datetime.now().timestamp(),
            function_name=function_name,
            module_name=module_name,
            total_steps=0,
            workflow_data=workflow_data
        )


def process_step(state: WorkflowStepState) -> typing.Tuple[bool, bool, WorkflowStepState]:
    """
    Process the next step of the workflow.
    """
    def requeue_step(state: WorkflowStepState, delay: int) -> typing.Tuple[bool, bool]:
        """
        Requeue the current step of the workflow.
        """
        # get the current state
        queue_message = {"Records": [{"workflow_state": state}]}
        # Add the step into the queue
        sqs_client = sqs.SqsClient()
        # queue_url = os.environ['WORKFLOW_QUEUE_URL']
        message_id = sqs_client.send_message(
            message_body=json.dumps(queue_message),
            delay=delay
        )
        # return the result
        success = True
        done = False
        return success, done

    try:
        done = False
        while not done:
            # get the next step
            function_name = state['function_name']
            # module = inspect.getmodule(state['module_name'])
            module = sys.modules[state['module_name']]
            # execute the next step
            step_function = getattr(module, function_name)

            success, done, next_function_name, delay, updated_data = step_function(state)
            # if error, end and return
            if not success:
                done = True
                # report the error
                logger.error(f"Error processing step: {state['function_name']}")
                break
            # update the state with any new data
            state["function_name"] = next_function_name
            state["workflow_data"] = updated_data
            state["total_steps"] += 1
            # if not done, requeue the next step
            if not done:
                if delay > 0:
                    requeue_step(state, delay)
                    break
                elif delay == 0 and next_function_name == function_name:
                    raise ValueError(f"Looping error: same function name ({function_name}) and no delay")
                elif state.get("total_steps") > 100:
                    raise ValueError(f"Looping error: total steps at function ({function_name}) > 100")
                else:
                    # we allow for immediate processing of the next step without delay
                    continue
            else:
                # if done, report the success
                logger.info(f"all steps for workflow {state.get("workflow_id")} completed successfully")
                break
            
    except Exception as e:
        logger.error(f"Error processing step: {e}")
        logger.error(f"{traceback.format_exc()}") 
        success = False
        done = True
    finally:
        # return the result
        return success, done, state


# class WorkflowStateMachine:
#     instance_id: str

#     def __init__(self, instance_id: str):
#         self.instance_id = instance_id

#     def get_state(self) -> typing.Dict[str, typing.Any]:
#         """
#         Get the state of the workflow.
#         """
#         # Get the state from the environment variable
#         state = os.environ.get('WORKFLOW_STATE', '{}')
#         # Parse the state
#         state = json.dumps(self)
#         # Return the state
#         return state
    
if __name__ == "__main__":
    pass
    # TODO: Create unit tests
    # Create a workflow state machine
    # workflow_state_machine = WorkflowStateMachine(instance_id='test')
    # Get the state
    # state = workflow_state_machine.get_state()
    # Print the state
    # print(state)
    # Print the type of the state
    # print(type(state))

    molly = []
    for i in range(50):
        instance_id=uuid.uuid4().hex
        molly.append(instance_id)
    pass
