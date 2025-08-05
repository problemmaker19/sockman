from .connection import Connection
from typing import Dict, Optional


class SocketManager():
    def __init__(self):
        self.pool: Dict[int, Connection] = {}

    def create_connection(self, id: int, host: str, port: int) -> Connection:
        if id in self.pool:
            raise ValueError(f"Connection with ID {id} already exists")
        conn = Connection(manager=self, host=host, id=id, port=port)
        self.pool[id] = conn
        return conn
    
    def delete_connection(self, id: int) -> bool:
        conn = self.pool.pop(id, None)
        if conn:
            conn._manager = None
            conn.disconnect()
            return True
        return False
    
    def get_connection(self, id: int) -> Optional[Connection]:
        return self.pool.get(id)
