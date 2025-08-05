"""
Sockman - Python Socket Connection Manager

A robust, flexible socket connection manager for Python applications.
"""

from .manager import SocketManager
from .connection import Connection

__version__ = "1.0.0"
__author__ = "problemmaker19"
__email__ = "iesambaev@gmail.com"

__all__ = [
    "SocketManager",
    "Connection",
]