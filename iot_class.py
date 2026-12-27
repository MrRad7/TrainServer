import os
import sys
import time
import subprocess
import logging
import psutil
import ping3

LOGGER = logging.getLogger(__name__)

class IoT_Device:
    #command is:  wemo.sh <IP addr> GETSTATE/ON/OFF
    CMD = '/home/mrrad/TrainServer/wemo.sh'

    # Initializer / Constructor
    def __init__(self, ip, mac='FF:FF:FF:FF:FF:FF'):
        self.ip = ip
        self.mac = mac
    
    def remove_newline(self, text):
	    text = text.replace("\r","")
	    text = text.replace("\n","")
	    return text
	
	
    def check_iot(self):
        try:
            result = ping3.ping(self.ip)
        except BaseException as e:
            LOGGER.error(f"{e}")
            LOGGER.error(f"IoT Device {self.ip} {self.mac} is NOT reachable, exiting.")
            return False
        
        LOGGER.debug(f"IoT Device {self.ip} {self.mac} is reachable.")       
        return True
	    
	
    def get_state(self):
        # state of 1 or 8 both mean 'ON'
	    LOGGER.debug("Wemo IP address: " + str(self.ip))
	    result = subprocess.check_output([self.CMD, self.ip, 'GETSTATE'])
	    result = result.decode('utf-8')
	    #print(result)
	    result = result.split('=')
	    #print("Result: " + str(result))
	    if(self.remove_newline(result[0]) == '8'): #this also means ON
                    result = 'ON'
            #print("LEN Result: " + str(len(result)))
	    elif(len(result) == 2):
                    result = result[1] #just want what's right of the newline
                    result = self.remove_newline(result)
                    #print("Result: " + str(result))
	    else:
                    result = 'ERROR'

	    if(result in ['ON','OFF']):
		    return result
	    else:
		    return 'ERROR'
		    
		    
    def change_state(self, new_state='OFF'):
	    new_state = new_state.upper()
	    #print("New_State: " + str(new_state))

	    if((new_state == 'ON') or (new_state == 'OFF')):
                    current_state = str(self.get_state()).upper()
                    time.sleep(2)
                    #print("CurrentState: " + str(current_state))

                    if(new_state == current_state):
                            return new_state
                    else:
                            result = subprocess.check_output([self.CMD, self.ip, new_state])
                            result = result.decode('utf-8')
                            result = self.remove_newline(result)
                            LOGGER.debug("Change_State Result: " + str(result))
                            if(result == '0'):
                                    return 'OFF'
                            elif (result == '1'):
                                    return 'ON'
                            else:
                                    return 'ERROR'
	    else:
		    LOGGER.error("State must be ON or OFF")
		    return 'ERROR'		
