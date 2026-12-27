'''Functions and Classes used by the TrainServer to talk with the message broker.'''
import sys
import os
import pika  #for rabbitMQ
from threading import Thread
import threading
import uuid
import json
import logging

LOGGER = logging.getLogger(__name__)

relay_lock = threading.Lock() #only one thread working on the relay at a time!
motor_lock = threading.Lock()


class PikaRpcClient:
    def __init__(self, parameters: pika.ConnectionParameters | None = None):
        self.connection = pika.Connection(parameters or pika.ConnectionParameters())
        self.channel = self.connection.channel()

        # Declare an exclusive, server-named callback queue
        result = self.channel.queue_declare(queue="", exclusive=True)
        self.callback_queue = result.method.queue

        self._lock = threading.Lock()
        self._pending: dict[str, dict] = {}

        self.channel.basic_consume(
            queue=self.callback_queue,
            on_message_callback=self._on_response,
            auto_ack=True,
        )

    def _on_response(self, ch, method, props, body):
        corr_id = props.correlation_id
        with self._lock:
            entry = self._pending.get(corr_id)

        if entry is not None:
            entry["response"] = body
            entry["event"].set()

    def call(self, routing_key: str, payload: bytes, timeout: float = 10.0) -> bytes:
        corr_id = str(uuid.uuid4())
        event = threading.Event()

        with self._lock:
            self._pending[corr_id] = {"event": event, "response": None}

        try:
            self.channel.basic_publish(
                exchange="",
                routing_key=routing_key,
                properties=pika.BasicProperties(
                    reply_to=self.callback_queue,
                    correlation_id=corr_id,
                ),
                body=payload,
            )

            if not event.wait(timeout=timeout):
                raise TimeoutError(f"RPC call to '{routing_key}' timed out after {timeout}s")

            return self._pending[corr_id]["response"]
        finally:
            with self._lock:
                self._pending.pop(corr_id, None)

    def close(self):
        self.connection.close()




def motorcontroller_wrapper(mycommand):
    #print("MotorController Command = %s\n" % (mycommand))
    LOGGER.debug("MotorController command = %s", (mycommand))
    command_json = json.dumps({"command" : str(mycommand)}, sort_keys=True)

     #Lock it up!
    motor_lock.acquire()

    #make connection to rabbitmq
    try:
        #relaycontroller_rpc = RelayControllerRpcClient()
        motorcontroller_rpc = PikaRpcClient(pika.ConnectionParameters(host="localhost"))
    except:
        LOGGER.error("Cannot make MotorControllerRpcClient() connection!")
        raise RuntimeError("Cannot make MotorControllerRpcClient() connection!")
        
   
    try:
        LOGGER.debug("Command_JSON: " + str(command_json))
        #response = motorcontroller_rpc.call(command_json, 'relaycontroller_queue')
        response = motorcontroller_rpc.call("motorcontroller_queue", command_json).decode()
    except:
        print("MotorController_rpc.call failed for (%s)\n" % (mycommand), file=sys.stderr)
        LOGGER.error("MotorController_rpc.call failed for (%s)", (mycommand))
        raise RuntimeError("MotorController_rpc.call failed ")

    
    
    
    #print("Response of %s = %s" % (mycommand, response), file=sys.stderr)
    LOGGER.debug("Response of %s = %s", mycommand, response)
    msg = "{'type': 'motorcontroller_wrapper', 'value': " + str(response) + "}"
    
    if mycommand == "info":
        LOGGER.debug("MotorController INFO")
        result_type = "motorcontroller_info"
    else:
        result_type = "motorcontroller_wrapper"
        
    response_dict= json.loads(response)
    msg = {
        "type": result_type,
        "value": response_dict,
        }
    msg_string = json.dumps(msg)
    LOGGER.debug(f"{msg_string}")
    
    #LOGGER.debug(str(msg))  #returning the string instead of outputting

    #close connection to rabbitmq
    motorcontroller_rpc.close()
       
    #Unlock it!
    motor_lock.release()
                   
    return msg_string
    
    



def relaycontroller_wrapper(mycommand, value=None):
    LOGGER.debug(f"RelayController command = {mycommand}  value= {value} ")
    command_json = json.dumps({"command" : str(mycommand), "value" : str(value)  }, sort_keys=True)
    
    #curr_thread = threading.get_ident()
    #print("Current thread: " + str(curr_thread))
    LOGGER.debug("Current thread: " + str(threading.current_thread().name))


    with relay_lock:  #lock and unlock automatically
        #make connection to rabbitmq
        try:
            #relaycontroller_rpc = RelayControllerRpcClient()
            relaycontroller_rpc = PikaRpcClient(pika.ConnectionParameters(host="localhost"))
        except:
            LOGGER.error("Cannot make RelayControllerRpcClient() connection!")
            raise RuntimeError("Cannot make RelayControllerRpcClient() connection!")
            
        

        try:
            LOGGER.debug("Command_JSON: " + str(command_json))
            #response = relaycontroller_rpc.call(command_json, 'relaycontroller_queue')
            response = relaycontroller_rpc.call("relaycontroller_queue", command_json).decode()
        except:
            print("RelayController_rpc.call failed for (%s)\n" % (mycommand), file=sys.stderr)
            LOGGER.error("RelayController_rpc.call failed for (%s)", (mycommand))
            raise RuntimeError("RelayController_rpc.call failed ")
            
        
        
        LOGGER.debug(f"Response of {mycommand} = {response}")
        
        if mycommand == "status":
            LOGGER.debug("STATUS")
            #msg = '{"type": "relay_status", "value": " + str(response) + "}'
            #response = str(response).replace('\\"', '"') 
            #print(f"RESPONSE: {response}")
            response_dict= json.loads(response)
            msg = {
                "type": "relay_status",
                "value": response_dict,
                }
            msg_string = json.dumps(msg)
            LOGGER.debug(f"MSG_STRING: {msg_string}")
        elif mycommand == "all_relays_off":
            msg = {
                "type": "all_relays_off",
                "value": str(response),
                }
            msg_string = json.dumps(msg)
            LOGGER.debug(f"ALL RELAYS OFF: {msg_string}") 
        else:
            LOGGER.debug("OTHER")
            response_dict= json.loads(response)
            msg = {
                "type": "other",
                "value": response_dict,
                }
            msg_string = json.dumps(msg)
            LOGGER.debug(f"OTHER: {msg_string}")
            
        #close connection to rabbitmq
        relaycontroller_rpc.close()
    
        #logging.debug("After closing relaycontroller_rpc.")
        #print("After closing for " + str(msg))
                          
        return msg_string

        
