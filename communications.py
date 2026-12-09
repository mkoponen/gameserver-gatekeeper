import asyncio
import websockets
import pydantic
from typing import Union
from datetime import date
from uuid import UUID, uuid4
from enum import Enum
from pydantic import BaseModel, EmailStr, Field, model_validator, ValidationError

CMD_ID_START = 1
CMD_ID_MAP = 2
CMD_ID_MY_MOVEMENT = 3
CMD_ID_OTHER_MOVEMENT = 4

counter=0

class StartGame(BaseModel):
    test: str    

class MyMovement(BaseModel):
    x: int
    y: int
    
class OtherMovement(BaseModel):
    player_num: int
    x: int
    y: int

class MapData(BaseModel):
    test: str
        

class Command(BaseModel):
    cmd_id: int
    data: Union[MapData, StartGame, Movement, dict]    
    
    @model_validator(mode='after')
    def check_map_data_requires_cmd(self):
        if isinstance(self.data, MapData):
            if self.cmd_id != CMD_ID_MAP:
                raise ValueError(f"MapData is only allowed when cmd_id is {CMD_ID_MAP}")
        return self # Always return self in a mode='after' validator
    @model_validator(mode='after')
    def check_start_game_requires_cmd(self):
        if isinstance(self.data, StartGame):
            if self.cmd_id != CMD_ID_START:
                raise ValueError(f"StartGame is only allowed when cmd_id is {CMD_ID_START}")
        return self
    @model_validator(mode='after')
    def check_my_movement_requires_cmd(self):
        if isinstance(self.data, MyMovement):
            if self.cmd_id != CMD_ID_MY_MOVEMENT:
                raise ValueError(f"MyMovement is only allowed when cmd_id is {CMD_ID_MY_MOVEMENT}")
        return self
    @model_validator(mode='after')
    def check_other_movement_requires_cmd(self):
        if isinstance(self.data, OtherMovement):
            if self.cmd_id != CMD_ID_OTHER_MOVEMENT:
                raise ValueError(f"OtherMovement is only allowed when cmd_id is {CMD_ID_OTHER_MOVEMENT}")        
        return self

class GameMessage(BaseModel):
    msg_id: int = Field(ge=0, le=65535)
    command: Command

async def start_connection(uri):
    try:
        websocket = await websockets.connect(uri)
        await send_msg(msg=make_msg(StartGame), uri=uri, sock=websocket)
        return websocket
        
    except websockets.exceptions.ConnectionClosed:
        return None
    except Exception as e:
        print(f"Failed to connect or send message: {e}")
        return None

def make_msg(the_class, args=None):
    global counter
    counter+=1
    if counter >= 65536:
        counter=0
    if the_class is StartGame:
        return GameMessage(msg_id=counter, command=Command(cmd_id=CMD_ID_START, data=StartGame(test="test")))
    elif the_class is MyMovement:
        return GameMessage(msg_id=counter, command=Command(msg_id=counter, cmd_id=CMD_ID_MY_MOVEMENT, data=MyMovement(x=args[0], y=args[1])))
    
    return None

async def send_msg(msg, uri, sock=None):
    try:
        # Connect to the WebSocket server
        if sock is None:
            sock = await websockets.connect(uri)
        
        message = msg.model_dump_json()
        await sock.send(message)
        return sock
            
    except Exception as e:
        print(f"Failed to connect or send message: {e}")
    return None

if __name__ == "__main__":
    print("This is a helper module")
