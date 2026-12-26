'''Health check functions used by the TrainServer.'''
# cleanup, exit_gracefully, is_valid_json, returnRandom, join_all_threads, 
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


def is_valid_json(json_string: str) -> bool:
    '''Validate a JSON string.'''
    try:
        json.loads(json_string)
        return True
    except json.JSONDecodeError:
        return False
        
    
def returnRandom(min=1, max=10)-> int:
    '''Return a random integer within a given range.'''
    out = random.SystemRandom().randint(min,max)
    return out   


def cleanup(message: str) -> None:
    '''Cleanup before exiting, if possible.'''
    LOGGER.info(f"Cleaning up.")
    

def exit_gracefully() -> None:
    STOP = 1
    #join_all_threads()
    timestamp = time.strftime("%Y-%m-%d %H:%M:%S") 
    LOGGER.error("Exiting at %s\n" % (str(timestamp)))
    sys.exit(0)



def join_all_threads():
    main_thread = threading.current_thread()
    for t in threading.enumerate():
        if t is main_thread:
            continue
        thread_name = t.getName()
        #print("Thread name = %s" % thread_name, file=sys.stderr)
        if thread_name.startswith('Dummy'):
            continue
        #print("Joining %s" % (t.getName()), file=sys.stderr)
        LOGGER.debug("Joining %s", t.getName())
        t.join(1.0)

