#TrainServer
TrainServer is a model train automation system for DC power layouts.
It is all written in Python and runs on a Raspberry Pi.

The system allows the train system to be controlled through a web interface.
The system uses magnetic sensors to determine where the trains are.

TrainServer depends on these repositories:
MotorController  - uses RabbitMQ messages to adjust the motorcontroller which adjusts DC power.
RelayController - uses RabbitMQ messages to turn on/off lights and segments of track.

TrainServer is using the following hardware:
WeMo switch to turn on and off power (power supply)
Pololu motorcontroller board to control the motor power
Sainsmart TCP/IP 8-port relay box to turn on/off track power blocks and accessories

The primary modules used in this repository are:
RabbitMQ/pikia (message/task queueing)
RPi.GPIO (control RPi pins and such)
Ouimeaux (Belkin WeMo python program and Python library)

 
