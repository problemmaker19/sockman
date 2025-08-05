import re
import asyncio
import socket
import time
import select
import threading
from collections import deque
from typing import List, Pattern
from timeit import default_timer as timer


class Connection:
    def __init__(self, manager: 'Socket_manager', host: str, id: int, port: int):
        self.id = id
        self._manager = manager
        self.should_run: bool = False
        self.host = host
        self.port = port
        self.sock = None
        self._connection_thread: Optional[threading.Thread] = None
        self.rbuff = bytearray()
        self.wbuff = bytearray()
        self.codec = 'utf-8'
        self.loop_interval: float = 0.3
        self.select_timeout = 5
        self._logs = deque(maxlen=100)

    def establish(self):
        if self.should_run:
            return True
        
        try:
            self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.sock.settimeout(10)
            self.sock.connect((self.host, self.port))
            self.sock.setblocking(False)
            self.should_run = True
            self._connection_loop()
        except Exception as e:
            print(e)
            self.disconnect()
            return False

    def connect_background(self) -> threading.Thread:
        """Start connection in own background thread - returns thread object."""
        if self._connection_thread and self._connection_thread.is_alive():
            return self._connection_thread
            
        self._connection_thread = threading.Thread(
            target=self.establish,
            daemon=True,
            name=f"Connection-{self.id}"
        )
        self._connection_thread.start()
        return self._connection_thread

    def _connection_loop(self):
        try:
            while self.should_run and self._manager and self.sock:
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
                if len(to_read) > 0 and self.sock:
                    try:
                        recv = self.sock.recv(1024)
                        if recv == b'':
                            self.disconnect()
                            break
                        self.rbuff.extend(recv)
                        self._logs.append(recv.decode(encoding=self.codec, errors='ignore'))
                    except Exception as e:
                        print(e)
                        self.disconnect()
                        break
                
                if len(to_write) > 0 and self.wbuff and self.sock:
                    try:
                        send_data = bytes(self.wbuff)
                        sent_len = self.sock.send(send_data)
                        del self.wbuff[:sent_len]
                    except Exception as e:
                        print(e)
                        self.disconnect()
                        break
                
                time.sleep(self.loop_interval)
        except Exception as e:
            print("Connection loop error")
        finally:
            self.disconnect()

    def disconnect(self):
        self.should_run = False
        if self._manager and self.id in self._manager.pool:
            self._manager.pool.pop(self.id, None)
        
        try:
            if self.sock:
                self.sock.shutdown(socket.SHUT_RDWR)
        except Exception:
            pass
        finally:
            if self.sock:
                self.sock.close()
                self.sock = None

    def get_logs(self) -> List[str]:
        return self._logs

    def clear_logs(self):
        self._logs.clear()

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
            del self.rbuff[:received_len]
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
            del self.rbuff[:received_len]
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