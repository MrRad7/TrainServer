'''Health check functions used by the TrainServer.'''
# check_rabbit_mq, check_motorcontroller, check_relaycontroller, getCPUtemperature
import time
import sys
import os
import datetime
import signal
import json
import psutil
import random
import logging
from threading import Thread
import threading
import subprocess
import uuid

from functools import lru_cache
from pydantic import BaseModel, Field, Json
from datetime import datetime
from typing import Any, AsyncGenerator


LOGGER = logging.getLogger(__name__)

        

def getCPUtemperature() -> str:
    ''' Get CPU temp of Raspberry Pi.'''
    #print("in getCPUtemperature function.")

    res = os.popen('vcgencmd measure_temp').readline()
    temp = res.replace("temp=","").replace("'C\n","")
    temp = float(temp)

    fahrenheit = 9.0/5.0 * temp + 32
    fahrenheit = round(fahrenheit,2)

    #print "Temp=%s %s " % (temp, fahrenheit)
    #msg = "\'%s %s\'" % (temp, fahrenheit)
    msg = f"{temp}/{fahrenheit}"
    #print("Temp=%s %s " % (temp, fahrenheit), file=sys.stderr)
    LOGGER.debug("Temp=%s %s ", temp, fahrenheit)


    if temp > 85:
        print("R-Pi too hot, exiting", file=sys.stderr)
        LOGGER.error("R-Pi too hot, exiting")
        sys.exit()        

    return str(msg)
    
    

def check_relaycontroller() -> bool:
    '''Check if RelayController_app is running.'''
    #relaycontroller_status updates the GUI
    #print("CHECKING RELAYCONTROLLER_STATUS !!!")
    try:
        #stat = os.system("systemctl status RelayController_app")
        stat = subprocess.call(["systemctl", "is-active", "--quiet", "RelayController_app"])
    except ValueError as e:
        msg = "{'type': 'ERROR', 'value': " + str(e) + "}"
        LOGGER.error(str(msg))
        output(str(msg))
        print("Error getting status of RelayController_app: %s" % str(e)) 
        raise
        
    if stat == 0: #this is good
        #check relaycontroller status
        return True        
    else:
        #RelayController_app is NOT running
        #attempt restart?
        return False



def check_motorcontroller() -> bool:
    '''Check if MotorController_app is running.'''
    #motorcontroller_status updates the GUI
    try:
        #stat = os.system("systemctl status MotorController_app")
        #stat = subprocess.check_output("systemctl status MotorController_app", shell=True)
        stat = subprocess.call(["systemctl", "is-active", "--quiet", "MotorController_app"])
    except ValueError as e:
        msg = "{'type': 'ERROR', 'value': " + str(e) + "}"
        LOGGER.error(str(msg))
        print("Error getting status of MotorController_app: %s" % str(e)) 
        raise
        
    if stat == 0: #this is good
        #check motorcontroller status
        #motorcontroller_wrapper("status")
        return True
    else:
        #MotorController_app is NOT running
        #attempt restart?
        return False
        
        

        
def check_rabbit_mq() -> bool:
    '''Check if rabbitmq-server is running.'''
    try:
        #stat = os.system("systemctl status rabbitmq-server")
        stat = subprocess.call(["systemctl", "is-active", "--quiet", "rabbitmq-server"])
    except ValueError as e:
        msg = "{'type': 'ERROR', 'value': " + str(e) + "}"
        LOGGER.error(str(msg))
        print("Error getting status of rabbitmq-server: %s" % str(e))
        raise

    if stat == 0: #this is good
        
        return True
    else:
        #rabbitmq-server is NOT running
        return False
