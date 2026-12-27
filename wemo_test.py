#!/usr/bin/python
from __future__ import print_function
from ouimeaux.environment import Environment
from ouimeaux.signals import statechange, receiver
import os
import sys
import time
import random
import requests

#pip-3.2 install requests ouimeaux

#wemo is the "smart" switch that the train transformer plugs into
wemo_ip = "192.168.1.191"  #this also gets checked later
wemo_mac = "EC:1A:59:F7:54:ED"

wemo_portlist = ["49153", "49152", "49154", "49155"]

wemo_cmd = "arp -n |grep -i \"" + wemo_mac + "\" |awk \'{print $1}\'"
wemo_ip = os.popen(wemo_cmd).readline()
print("Wemo IP address is ", wemo_ip, file=sys.stderr)

good_port = 0
current_state = 0
        
for port in wemo_portlist:
        #print("Port: ", port, file=sys.stderr)

        request_base = "http://" + str(wemo_ip).rstrip() + ':' + str(port).rstrip()
        request_base = request_base.rstrip(os.linesep)

        try:
                page = requests.get(request_base)
                #print("Page: ",page.text, file=sys.stderr)
                if '404' in page.text:
                        #print("This is it", file=sys.stderr)
                        good_port = port
                        break
        except:
                print("Not Wemo port: ", port, file=sys.stderr)

print("Good Port=", good_port, file=sys.stderr)

       
#def on_switch(switch):
#        print("Switch Found ",switch.name)

       
#env = Environment(on_switch)
env = Environment()


env.start()
#env.discover(3)
switch = env.get_switch('Train')
#switch = env.get_switch('WeMo Insight Lamp')
state = switch.get_state()
      

print("State is ", state, file=sys.stderr)
current_state = state

#env.wait()
while True:
            try:
                    time.sleep(0.5)
                    state = switch.get_state()
                    #print("Looping..", file=sys.stderr)
                    if state != current_state:
                        if state <= 1:
                            #print("changed..", file=sys.stderr)
                            current_state = state
                            print("State is ", current_state, file=sys.stderr)
            except KeyboardInterrupt:
                    print("Goodbye!", file=sys.stderr)
                    sys.exit()
     
        
        
