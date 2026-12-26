# Version 6.0
# December 23, 2026

# Pololu motorcontroller to run the train.  Made things more generic.
# Pololu High-Power Simple Motor Controller G2 18v15
# https://www.pololu.com/product/1363
#
# Removed most of the global variables and installed a sqlite database
# Added a magnetic hall sensor to improve tracking accuracy.
#
#apt-get install libxml2-dev libxslt-dev python-dev
# 
# Using UV for isolation and packaging.
# Using FastAPI, nginx, uvicorn for speed and separation.
# Using built-in Server Side Events
#


import time
import sys
import os
import datetime
import signal
import json
import psutil
import pika  #for rabbitMQ
from pika.exceptions import ConnectionClosed
from pika.exchange_type import ExchangeType
import random
import logging
from threading import Thread
import threading
import subprocess
import uuid
import RPi.GPIO as GPIO

from functools import lru_cache
from pydantic import BaseModel, Field, Json
from datetime import datetime
from typing import Any, AsyncGenerator

from health_checks import check_rabbit_mq, check_motorcontroller,  check_relaycontroller, getCPUtemperature
from utility_functions import cleanup, exit_gracefully, is_valid_json, returnRandom, join_all_threads
from trainsite_database import TrainDatabaseClass

from configparser import ConfigParser
from wemo_functions import *


CONFIG_FILE = '/home/mrrad/TrainServer/TrainServer.config'

LOG_LEVEL = logging.DEBUG

HEALTH_CHECK_TIME = 60

LOG_FILENAME = '/var/log/TrainServer/TrainServer.log'

#rabbitmq_pid_file = "/var/run/rabbitmq/pid"
rabbitmq_pid_file = "/var/lib/rabbitmq/mnesia/rabbit@raspberrypi-train.pid"

COMMAND_QUEUE = "train_command_queue"
STATUS_QUEUE = "train_status_queue"


ERROR_CODE = -1

STOP = 0

thread_list = list()

stop_event = threading.Event() #used to stop threads

relay_lock = threading.Lock() #only one thread working on the relay at a time!


class MessagePayload(BaseModel):
    '''Pydantic model for status messages.'''
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    message_type: str
    # Tries to parse as JSON first; falls back to str if invalid JSON
    message_value: Json[Any] | str = Field(union_mode="left_to_right")
    
    

def output(output_string='') -> None:
    timestamp = time.strftime("%Y-%m-%d %H:%M:%S")
    #output("%s Response=%s  ID:%s\n" % (str(timestamp), str(response), str(props.correlation_id)) )
    output_string = str(timestamp) + ':' + str(output_string)
    
    if logging.DEBUG :   
        print("%s" % output_string)
        LOGGER.debug(str(output_string))
    else :
        LOGGER.info(str(output_string))
        
    

outputFunction = output  #an alias for old code


def send_status_message(msg_type: str = "info", message_value: str = "message")-> None: 
    ''' Send a message to the train_status_queue.'''
    LOGGER.debug(f"Sending {msg_type}  : {message_value}")
    #msg_type = "info"
    #message_value = "health_check"
    
    #print(f"send_status_message  type:{type(message_value)} {message_value}")
    #make sure the message_value is JSON
    '''
    if not is_valid_json(message_value):
        LOGGER.error(f"Message is not valid JSON: {message_value}")
    '''    
    
    message = MessagePayload(message_type=msg_type, message_value=message_value)
    #message = message.model_dump_json()
    status_channel.basic_publish(exchange="", routing_key="train_status_queue", body=message.model_dump_json(),)
    






def update_lights(value: str = "off") -> bool:
    if value.lower() == 'on': #turn on
        result = relaycontroller_wrapper('1', 'ON')
    else:
        result = relaycontroller_wrapper('1', 'OFF')
        
    LOGGER.debug(f"update_lights Result = {result}")
    
    if is_valid_json(result):
        value_dict = json.loads(result)
        returnvalue = value_dict['value']['ReturnValue']
        LOGGER.debug(f"VALUE: {returnvalue}")
        
        if value.lower() == 'on' and returnvalue == '01':
            return True
        elif value.lower() == 'off' and returnvalue == '00':
            return True
        else:
            return False
    else:
        return False
        
    
    
#@lru_cache(maxsize=100)  #works great here
def check_command(body):
    '''Make sure the command is valid.'''
    try:
        command_json = str(body.decode("utf-8","strict"))
    except:
        LOGGER.error("Command is not a byte code: %s\n" % (str(body)))
        return ERROR_CODE

    
    output("check_command command = %s\n" % (command_json))
    LOGGER.debug(f"Check_command command = {command_json}") 
    
    if not is_valid_json(command_json):
        LOGGER.error("Command is not valid JSON: %s\n" % (str(body)))
        return ERROR_CODE
        
    try:
        #wrap this all in a "Try" for error checking!
        parsed_json = json.loads(command_json)
        #output("JSON=%s\n" % (parsed_json))
    except:
        LOGGER.error("JSON Loads failed=%s\n" % (str(parsed_json)))
        return ERROR_CODE


    try:
        my_command = parsed_json['command']
        LOGGER.debug("Command received = %s" % (my_command))
    except:
        LOGGER.error("No command given in JSON: %s\n" % (str(parsed_json)))
        return ERROR_CODE

    
    
    match my_command:
        case "lights":
            my_value = parsed_json['value']
            LOGGER.info(f"LIGHTS COMMAND: {my_value}")
            result = update_lights(my_value)
            return result
        case _:  #this is the default/wildcard case
            output(f"Unknown command {my_command}")
            result = {"command": my_command, "result": "unknown_command"}
            return result
            
    



#@lru_cache(maxsize=100)
def process_command(ch, method, props, body):
    #body should be a byte code 
    #print(type(body), repr(body))

    LOGGER.debug(f"process_command   body: {body}")
        
    response = check_command(body)
    
    LOGGER.debug(f"Check_Command Response: {response}")
    #print(type(response))
    
    if response == -1:
    	LOGGER.debug("Received -1 response, returning")
    	response = {"command": str(body.decode()), "message": "ERROR", "value": "-1"}

    #might not need to convert into JSON
    #response needs to be in JSON format
    #response = json.dumps({"response" : response}, sort_keys=True)
    #print(type(response))

    #timestamp = time.strftime("%Y-%m-%d %H:%M:%S")
    #output("%s Response=%s  ID:%s\n" % (str(timestamp), str(response), str(props.correlation_id)) )
    output("Response=%s  ID:%s\n" % (str(response), str(props.correlation_id)) )

    ch.basic_publish(exchange='',
                     routing_key=props.reply_to,
                     properties=pika.BasicProperties(correlation_id = \
                                                         props.correlation_id),
                     body=str(response))
    
    #ch.basic_ack(delivery_tag = method.delivery_tag, multiple = False)
    ch.basic_ack(delivery_tag = method.delivery_tag)

    




		


    
      
def health_check() -> None:
    LOGGER.debug("In Health Check")
    #print("\nhealth_check\n")
    
    
    msg_type = "info"
    message_value = "health_check"
   
    #send_status_message(msg_type, message_value)
    
    try:
	    #print("Checking rabbit_mq.")
	    # check_rabbit_mq
	    if check_rabbit_mq():
	        msg = "rabbitmq-server is running"
	        LOGGER.debug(f"ValidRabbit: {msg}")
	        send_status_message("rabbitmq_status", str(msg))
	    else:
	        msg = "rabbitmq-server is NOT running"
	        LOGGER.error(f"ValidRabbit: {msg}")
	        send_status_message("rabbitmq_status", str(msg))
	    
	    # check_motorcontroller    
	    if check_motorcontroller():
	        msg = "MotorController_app is running"
	        LOGGER.debug(f"ValidMotorController: {msg}")
	        send_status_message("motorcontroller_status", str(msg))
	    else:
	        msg = "MotorController_app is NOT running"
	        LOGGER.error(f"ValidMotorController: {msg}")
	        send_status_message("motorcontroller_status", str(msg))
	    
	    # check_relaycontroller
	    if check_relaycontroller():
	        msg = "RelayController_app is running"
	        LOGGER.debug(f"ValidRElayController: {msg}")
	        send_status_message("relaycontroller_status", str(msg))
	    else:
	        msg = "RelayController_app is NOT running"
	        LOGGER.error(f"ValidRelayController: {msg}")
	        send_status_message("relaycontroller_status", str(msg))    
	    
	    
	    cpu_temp = getCPUtemperature()
	    send_status_message("temp", str(cpu_temp))
	    
    except ValueError as e:
        LOGGER.error(f"Error in health_check. {e}")
        

		
def relaycontroller_wrapper(mycommand, value=None):
    LOGGER.debug(f"RelayController command = {mycommand}  value= {value} ")
    command_json = json.dumps({"command" : str(mycommand), "value" : str(value)  }, sort_keys=True)
    
    #curr_thread = threading.get_ident()
    #print("Current thread: " + str(curr_thread))
    LOGGER.debug("Current thread: " + str(threading.current_thread().name))

    #Lock it up!
    relay_lock.acquire()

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
        print(f"MSG_STRING: {msg_string}")
        outputFunction(msg_string)
    elif mycommand == "all_relays_off":
        print("All RELAYS OFF")
        
        msg = {
            "type": "all_relays_off",
            "value": str(response),
            }
        msg_string = json.dumps(msg)
        outputFunction(msg_string) 
    else:
        LOGGER.debug("OTHER")
        response_dict= json.loads(response)
        msg = {
            "type": "other",
            "value": response_dict,
            }
        msg_string = json.dumps(msg)
        outputFunction(msg_string)
        
    #close connection to rabbitmq
    relaycontroller_rpc.close()
    
    #Unlock it!
    relay_lock.release()
    
    #logging.debug("After closing relaycontroller_rpc.")
    #print("After closing for " + str(msg))
                      
    return msg_string


 
def motorcontroller_wrapper(mycommand):
    #print("MotorController Command = %s\n" % (mycommand))
    LOGGER.debug("MotorController command = %s", (mycommand))
    command_json = json.dumps({"command" : str(mycommand)}, sort_keys=True)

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
    outputFunction(msg_string)
    
    #outputFunction(str(msg))  #returning the string instead of outputting

    #close connection to rabbitmq
    motorcontroller_rpc.close()
                      
    return msg_string
    
 
    
		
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
        
        

   

        

        
def health_check_thread(event):
    while not event.is_set():
        health_check()
        time.sleep(10)
    LOGGER.info("health_check_thread is stopping gracefully.")
    return 0
    
 
''' 
def on_message(ch, method_frame, _header_frame, body):
    thread_id = threading.get_ident()
    LOGGER.info('Worker thread %s received delivery_tag=%s body=%r', thread_id,
                method_frame.delivery_tag, body)
    # Simulate slow work; heartbeats keep flowing on the IOLoop thread,
    # so the broker does not close the connection.
    time.sleep(random.randint(1, 10))

    try:
        ch.basic_ack(delivery_tag=method_frame.delivery_tag)
        LOGGER.info('Acked delivery_tag=%s', method_frame.delivery_tag)
    except ConnectionClosed:
        # Connection closed (likely Ctrl-C) while this worker was sleeping.
        # The broker will redeliver this un-acked message to the next
        # consumer, so dropping it here is safe.
        LOGGER.info('Skipping ack for delivery_tag=%s: connection closed',
                    method_frame.delivery_tag)
'''

def all_relays_off() -> bool:
    ''' Turn off all relays. '''
    response = relaycontroller_wrapper("all_relays_off")
    LOGGER.debug(f"All relays off = {response}")
    response_dict = json.loads(response)
    if str(response_dict['value']) == "44": #this is good
        return True
    else:
        return False
	      

#hall_sensor1 is at the start of the straight	
#channel is the pin number
def hall_sensor1_callback(channel) -> None:
	#print("Hall_Sensor1!!!!!!", file=sys.stderr)
	#LOGGER.info("Hall_Sensor1 !!!!!!")
	

	#reduce false positives.  there are many false positives.
	# wait sleep time and then see if still high
	
	cur_value = GPIO.input(hall_sensor1)
	#print("TYPE for cur_value: ", str(type(cur_value)))
	#LOGGER.debug("Current value = %s" % str(cur_value))
	
	#time.sleep(0.05) #original time
	#time.sleep(0.01) #new time
	#time.sleep(0.08 / 1000) #time in milliseconds - orig
	#time.sleep(0.20 / 1000) 
	time.sleep(0.1) 
	if GPIO.input(hall_sensor1) != GPIO.HIGH: #not still high after time
		#print("False Positive on Hall_Sensor_1!", file=sys.stderr)
		LOGGER.debug("False Positive on Hall_sensor1!")
		return
	
	LOGGER.info("") #blank	
	LOGGER.info("Good Hall_sensor1")
	LOGGER.info("") #blank
	
	epoch_time = int(time.time())
	result = TrainDatabase.update_record("mag_sensor5_ts", epoch_time)
	
	#add logic here to deal with extra "good" hits
	time.sleep(1) #wait 1 second in between valid hits
		
	
	
	msg = "hall_sensor1 at " + str(epoch_time)
	msg = "{'type': 'message', 'value': " + "\'" + msg + "\'" + "}"
	outputFunction(str(msg))
	
	#loop_time = epoch_time - loop_time
	#TrainData.loop_count += 1
	result = TrainDatabase.update_record("loop_count", TrainDatabase.get_item("loop_count") + 1)
	
	#TrainData.total_loop_count += 1
	result = TrainDatabase.update_record("total_loop_count", TrainDatabase.get_item("total_loop_count") + 1)
	
	#loops_left = max_loop_count - loop_count
	#TrainData.loops_left = TrainData.loops_left - 1
	loops_left = TrainDatabase.get_item("loops_left") #get current loops_left
	loops_left -= 1  #decrement loops_left by 1
	print(f"LOOPS LEFT: {loops_left}")
	result = TrainDatabase.update_record("loops_left", loops_left) #update with new value
	
	result = TrainDatabase.update_record("loop_time", epoch_time - TrainDatabase.get_item("loop_time") )
	

    #update loop count
	current_time = int(time.time())

	msg = "\'%s\'" % (loops_left)
	msg = "{'type': 'loops_left', 'value': " + msg + "}"
	outputFunction(str(msg))

	
	#result = TrainDatabase.update_record("loops_left", loops_left) #should be 1 lower than before
	result = TrainDatabase.update_record("last_location", 5)
	
	if (TrainDatabase.get_item("loops_left") <= 0):
            #print("LOOP OVER...", file=sys.stderr)
            LOGGER.info("LOOP OVER...")
            end_loop()  #disabled for now, needs debugging!
	
	



def main_loop() -> None:
    LOGGER.debug(f"In main loop.")
    
    #msg_type = "info"
    #message_value = "testing"
    #send_status_message(msg_type, message_value)
    
   
    
    relay_status = relaycontroller_wrapper("status")
    send_status_message("relay_status", str(relay_status))
    
    motorcontroller_info = motorcontroller_wrapper("info")  #gets output from the wrapper
    send_status_message("motorcontroller_info", str(motorcontroller_info))
    
    time.sleep(2)
    
        
##########################################################################################
##########################################################################################
##########################################################################################
if __name__ == "__main__":
    ### Initialize ######
    #print(f"{STATUS_QUEUE} {type(STATUS_QUEUE)}")
    
    TrainDatabase = TrainDatabaseClass(False) #new database, suppress SQL echo
    
    #parse config file
    parser = ConfigParser()
    
    try:
        parser.read(CONFIG_FILE)
        #parser.read(TrainDatabase.get_item("config_file"))
    except:
        print("Cannot open configuration file: (%s); exiting." % (TrainDatabase.get_item("config_file")), file=sys.stderr)
        sys.exit()
        
    wemo_ip = parser.get('train_server', 'wemo_ip')
    TrainDatabase.update_record("wemo_ip", wemo_ip)
    wemo_mac = parser.get('train_server', 'wemo_mac')
    TrainDatabase.update_record("wemo_mac", wemo_mac)
    log_filename = parser.get('train_server', 'log_filename')
    TrainDatabase.update_record("log_filename", log_filename)
    state_filename = parser.get('train_server', 'state_filename')
    TrainDatabase.update_record("state_filename", state_filename)
    rabbitmq_pid_file = parser.get('train_server', 'rabbitmq_pid_file')
    TrainDatabase.update_record("rabbitmq_pid_file", rabbitmq_pid_file)
    log_level = parser.get('train_server', 'log_level')
    TrainDatabase.update_record("log_level", log_level)
    
    
    
    # enable logging
    logging.getLogger("pika").setLevel(logging.WARNING)
    
    #LOG_FORMAT = ('%(levelname) -10s %(asctime)s %(name) -30s %(funcName) '
    #          '-35s %(lineno) -5d: %(message)s')
              
    LOG_FORMAT ="%(asctime)s [%(levelname)s] %(name)s %(lineno)s: %(message)s"
              
    #translate string log level to a numeric log level
    #numeric_level = getattr(logging, log_level.upper(), 10)
   
    #logging.basicConfig(stream=sys.stdout, level=logging.INFO, format=LOG_FORMAT)
    
    try:
        #logging.basicConfig(filename=log_filename, level=logging.DEBUG)
        logging.basicConfig(
            #filename=LOG_FILENAME, 
            level=LOG_LEVEL,
            format=LOG_FORMAT,
            handlers=[
                logging.FileHandler(LOG_FILENAME, encoding="utf-8"),
                logging.StreamHandler(sys.stdout),
                ],
            )
            
    except IOError:
        print("Could not open log file:", LOG_FILENAME, file=sys.stderr)
        print("Exiting.", file=sys.stderr)
        sys.exit()
  
    LOGGER = logging.getLogger(__name__)
    
    LOGGER.info("Starting TrainServer")




    # Make sure that RabbitMQ is running!
    if not check_rabbit_mq():
        LOGGER.error(f"RabbitMQ is NOT running, exiting!")
        sys.exit()
        #attempt restart?
        
    
    
    # Setup the Raspberry Pi GPIO 
    GPIO.setmode(GPIO.BCM)
    
    hall_sensor1 = 26 #GPIO pin 26
    GPIO.setup(hall_sensor1, GPIO.IN, pull_up_down=GPIO.PUD_UP)  
    #GPIO.add_event_detect(hall_sensor1, GPIO.RISING, callback=lambda x: hall_sensor1_callback()) #no bounce time
    GPIO.add_event_detect(hall_sensor1, GPIO.RISING, callback=hall_sensor1_callback) #no bounce time
  
    
    #initialize track sections by turning relays off
    if not all_relays_off():
        LOGGER.error(f"Could not turn off all relays, exiting!")
        sys.exit()
    
    
    

    # Configure RabbitMQ event loop
    #connection = pika.BlockingConnection(pika.ConnectionParameters(
    #        host='localhost', heartbeat=600, blocked_connection_timeout=300))
            
   
    # Heartbeat is short to demonstrate that it survives long-running
    # work on the per-channel worker thread.
    parameters = pika.ConnectionParameters(
        credentials=pika.PlainCredentials('guest', 'guest'),
        heartbeat=5, host='localhost', 
    )
    
    connection = pika.Connection(parameters)
    
    
    command_channel = connection.channel()
    status_channel = connection.channel()
    status_channel.basic_qos(prefetch_count=1)
    
    #channel.queue_declare(queue='relaycontroller_queue', durable=True, exclusive=False, auto_delete=False)
    
    #delete queues first
    #command_channel.queue_delete(queue=COMMAND_QUEUE)
    #status_channel.queue_delete(queue=STATUS_QUEUE)
    
    
    arguments = {
    'x-max-length': 20,            # Max 20 messages
    'x-max-length-bytes': 10485760,  # Max 1 MB total body size
    'x-overflow': 'drop-head'   # Optional: 'drop-head' (default) or 'reject-publish'
    }

    
    
    # Create queues with options
    command_channel.queue_declare(queue=COMMAND_QUEUE, durable=True)
    status_channel.queue_declare(queue=STATUS_QUEUE, durable=True, arguments=arguments)
    
    LOGGER.debug("Clearing the queue.")
    command_channel.queue_purge(COMMAND_QUEUE)
    status_channel.queue_purge(STATUS_QUEUE)
    
    
    command_channel.basic_qos(prefetch_count=1)
    command_channel.basic_consume(queue=COMMAND_QUEUE, on_message_callback=process_command, auto_ack=False,)
    
    #status_channel.basic_publish(exchange="", routing_key="train_status_queue", body="testing",)
    
    # Start thread to check health
    health_check_thread = threading.Thread(target=health_check_thread, args=(stop_event,), name="HealthCheckThread", daemon=True)
    health_check_thread.start()

    # Start RabbitMQ event loop
    print(" [x] Awaiting RPC requests")

    try:
        running = 1
        
        while running:
            # Check for messages and handle heartbeats without blocking indefinitely
            #connection.process_data_events(time_limit=1)
            main_loop()
            
            
            
    finally:
        connection.close()
    
    
        
    '''
    try:
        command_channel.start_consuming()
        print("HI")
    except KeyboardInterrupt:
        command_channel.stop_consuming()
        command_connection.close()    
        exit_gracefully()
    '''
    
    


