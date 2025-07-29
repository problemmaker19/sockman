import re
import asyncio
import socket
import time
import select
from typing import Dict, List, Pattern
from timeit import default_timer as timer


class Socket_manager():
    def __init__(self):
        self.pool: Dict[int, Connection] = {}

    def create_connection(self, id: int, host: str):
        conn: Connection = Connection(self, host=host, id=id)
        self.pool[id] = conn
    
    def delete_connection(self, id: int):
        conn = self.pool.pop(id, None)
        if conn:
            conn.disconnect()

class Connection:
    def __init__(self, manager, host: str, id: int, port: int):
        self.id = id
        self.manager = manager
        self.is_connected: bool = False
        self.host = host
        self.port = port
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.rbuff = bytearray()
        self.wbuff = bytearray()
        self.codec = 'utf-8'
        self.loop_interval: float = 0.3
        self.select_timeout = 5
        self.logs = ''
        self.sock.settimeout(10)

    def establish(self):
        address = (self.host, self.port,)
        try:
            self.sock.connect(address)
        except Exception as e:
            print(e)
            self.disconnect()
            return
        self.sock.setblocking(False)
        self.is_connected = True
        while self.is_connected and self.sock:
            try:
                to_read, to_write, _ = \
                    select.select(
                        [self.sock],
                        [self.sock] if self.wbuff else [],
                        [],
                        self.select_timeout)
            except Exception as e:
                print(e)
                self.disconnect()
                break

            if len(to_read) > 0:
                try:
                    recv = self.sock.recv(1024)
                    if recv == b'':
                        self.disconnect()
                        break
                    self.rbuff.extend(recv)
                    self.logs = self.logs + recv.decode(encoding=self.codec, errors='ignore')
                except Exception as e:
                    print(e)
                    self.disconnect()
                    break
            
            if len(to_write) > 0:
                try:
                    if len(self.wbuff) > 0:
                        send_data = bytes(self.wbuff)
                        sent_len = self.sock.send(send_data)
                        self.wbuff[:sent_len] = b''
                except Exception as e:
                    print(e)
                    self.disconnect()
                    break
            
            time.sleep(self.loop_interval)

    def disconnect(self):
        try:
            self.activator.pool.pop(self.id, None)
            self.sock.shutdown(2)
        except Exception:
            pass
        finally:
            self.is_connected = False
            self.sock.close()

    def write(self, msg: List[str | int] | str):
        for v in msg:
            if isinstance(v, int):
                if v == 0:
                    self.read()
                    continue
                time.sleep(v)
                continue
            self.wbuff.extend(v.encode(encoding=self.codec, errors='ignore'))
    
    async def awrite(self, msg: List[str | int] | str):
        for v in msg:
            if isinstance(v, int):
                if v == 0:
                    await self.aread()
                    continue
                await asyncio.sleep(v)
                continue
            self.wbuff.extend(v.encode(encoding=self.codec, errors='ignore'))
    
    def read(self, timeout: int = 2):
        begin = timer()
        result = ''
        while True:
            time.sleep(self.loop_interval)
            received_len = len(self.rbuff)
            current = timer()
            if received_len == 0:
                if current - begin >= timeout:
                    return result
                continue
            result += self.rbuff[:received_len].decode(encoding=self.codec, errors='ignore')
            self.rbuff[:received_len] = b''
            self.rbuff[:received_len] = b''
            begin = current

    async def aread(self, timeout: int = 2):
        begin = timer()
        result = ''
        while True:
            await asyncio.sleep(self.loop_interval)
            received_len = len(self.rbuff)
            current = timer()
            if received_len == 0:
                if current - begin >= timeout:
                    return result
                continue
            result += self.rbuff[:received_len].decode(encoding=self.codec, errors='ignore')
            self.rbuff[:received_len] = b''
            begin = current
    
    async def awrite_until(self, msg: List[str | int] | str, expected: Pattern, timeout: int, interval: float):
        output = ''
        begin = timer()
        while not re.search(expected, output):
            await asyncio.sleep(interval)
            await self.awrite(msg)
            output = self.rbuff.decode(encoding=self.codec, errors='ignore')
            current = timer()
            if current - begin >= timeout:
                break