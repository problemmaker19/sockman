"""Tests for Connection class."""
import pytest
import asyncio
import threading
import time
import socket
from unittest.mock import Mock, patch, call
from sockman import SocketManager

class TestConnection:
    """Test Connection functionality."""
    
    def test_connection_initialization(self):
        """Test connection initialization."""
        manager = SocketManager()
        conn = manager.create_connection(1, "localhost", 23)
        
        assert conn.id == 1
        assert conn.host == "localhost"
        assert conn.port == 23
        assert conn._manager == manager
        assert conn.should_run is False
        assert conn.sock is None
        assert isinstance(conn.rbuff, bytearray)
        assert isinstance(conn.wbuff, bytearray)
        assert conn.codec == 'utf-8'
    
    @patch('socket.socket')
    def test_establish_failure(self, mock_socket_class):
        """Test connection establishment failure."""
        mock_socket_instance = Mock()
        mock_socket_class.return_value = mock_socket_instance
        mock_socket_instance.connect.side_effect = Exception("Connection failed")
        
        manager = SocketManager()
        conn = manager.create_connection(1, "localhost", 23)
        
        # Mock disconnect to verify it's called
        with patch.object(conn, 'disconnect') as mock_disconnect:
            result = conn.establish()
            
            assert result is False
            mock_disconnect.assert_called_once()
    
    def test_connect_background(self):
        """Test starting connection in background thread."""
        manager = SocketManager()
        conn = manager.create_connection(1, "localhost", 23)
        
        # Mock establish to avoid actual connection
        with patch.object(conn, 'establish') as mock_establish:
            thread = conn.connect_background()
            
            assert isinstance(thread, threading.Thread)
            assert thread.name == "Connection-1"
            assert thread.daemon is True
            assert conn._connection_thread == thread
    
    def test_connect_background_existing_thread(self):
        """Test connect_background with existing thread."""
        manager = SocketManager()
        conn = manager.create_connection(1, "localhost", 23)
        
        # Create a mock thread
        mock_thread = Mock()
        mock_thread.is_alive.return_value = True
        conn._connection_thread = mock_thread
        
        # Call connect_background again
        result_thread = conn.connect_background()
        
        # Should return existing thread
        assert result_thread == mock_thread
        mock_thread.start.assert_not_called()  # Should not start again
    
    def test_write_string(self):
        """Test writing string data."""
        manager = SocketManager()
        conn = manager.create_connection(1, "localhost", 23)
        
        conn.write("Hello World")
        
        expected = "Hello World".encode('utf-8')
        assert conn.wbuff == expected
    
    def test_write_list(self):
        """Test writing list of strings."""
        manager = SocketManager()
        conn = manager.create_connection(1, "localhost", 23)
        
        conn.write(["Hello", " ", "World"])
        
        expected = "Hello World".encode('utf-8')
        assert conn.wbuff == expected
    
    def test_write_with_sleep(self):
        """Test write with sleep commands."""
        manager = SocketManager()
        conn = manager.create_connection(1, "localhost", 23)
        
        # Mock time.sleep to avoid actual sleeping
        with patch('time.sleep') as mock_sleep:
            conn.write(["Hello", 1, "World"])  # 1 = sleep 1 second
            
            expected = "HelloWorld".encode('utf-8')
            assert conn.wbuff == expected
            mock_sleep.assert_called_once_with(1)
    
    @pytest.mark.asyncio
    async def test_awrite_string(self):
        """Test async writing string data."""
        manager = SocketManager()
        conn = manager.create_connection(1, "localhost", 23)
        
        await conn.awrite("Hello World")
        
        expected = "Hello World".encode('utf-8')
        assert conn.wbuff == expected
    
    @pytest.mark.asyncio
    async def test_awrite_list(self):
        """Test async writing list of strings."""
        manager = SocketManager()
        conn = manager.create_connection(1, "localhost", 23)
        
        await conn.awrite(["Hello", " ", "World"])
        
        expected = "Hello World".encode('utf-8')
        assert conn.wbuff == expected
    
    @pytest.mark.asyncio
    async def test_awrite_with_sleep(self):
        """Test async write with sleep commands."""
        manager = SocketManager()
        conn = manager.create_connection(1, "localhost", 23)
        
        # Mock asyncio.sleep to avoid actual sleeping
        with patch('asyncio.sleep') as mock_sleep:
            await conn.awrite(["Hello", 1, "World"])  # 1 = sleep 1 second
            
            expected = "HelloWorld".encode('utf-8')
            assert conn.wbuff == expected
            mock_sleep.assert_called_once_with(1)
    
    def test_read_empty_buffer(self):
        """Test reading from empty buffer."""
        manager = SocketManager()
        conn = manager.create_connection(1, "localhost", 23)
        
        # Mock time.sleep to avoid actual sleeping
        with patch('time.sleep') as mock_sleep:
            result = conn.read(timeout=0.1)
            
            assert result == ""
            # Should have called sleep multiple times due to timeout
            assert mock_sleep.call_count > 0
    
    def test_read_with_data(self):
        """Test reading with data in buffer."""
        manager = SocketManager()
        conn = manager.create_connection(1, "localhost", 23)
        
        # Add data to buffer
        test_data = "Hello World".encode('utf-8')
        conn.rbuff.extend(test_data)
        
        result = conn.read(timeout=0.1)
        
        assert result == "Hello World"
        assert len(conn.rbuff) == 0  # Buffer should be cleared
    
    @pytest.mark.asyncio
    async def test_aread_empty_buffer(self):
        """Test async reading from empty buffer."""
        manager = SocketManager()
        conn = manager.create_connection(1, "localhost", 23)
        
        # Mock asyncio.sleep to avoid actual sleeping
        with patch('asyncio.sleep') as mock_sleep:
            result = await conn.aread(timeout=0.1)
            
            assert result == ""
            assert mock_sleep.call_count > 0
    
    @pytest.mark.asyncio
    async def test_aread_with_data(self):
        """Test async reading with data in buffer."""
        manager = SocketManager()
        conn = manager.create_connection(1, "localhost", 23)
        
        # Add data to buffer
        test_data = "Hello World".encode('utf-8')
        conn.rbuff.extend(test_data)
        
        result = await conn.aread(timeout=0.1)
        
        assert result == "Hello World"
        assert len(conn.rbuff) == 0  # Buffer should be cleared
    
    def test_disconnect(self):
        """Test disconnect functionality."""
        manager = SocketManager()
        conn = manager.create_connection(1, "localhost", 23)
        
        # Create a mock socket
        mock_sock = Mock()
        conn.sock = mock_sock
        
        # Mock the manager pool
        manager.pool[1] = conn
        
        conn.disconnect()
        
        assert conn.should_run is False
        assert 1 not in manager.pool
        mock_sock.shutdown.assert_called_once_with(socket.SHUT_RDWR)
        mock_sock.close.assert_called_once()
    
    def test_disconnect_no_socket(self):
        """Test disconnect when no socket exists."""
        manager = SocketManager()
        conn = manager.create_connection(1, "localhost", 23)
        
        # Don't create actual socket, just test disconnect
        conn.disconnect()
        
        assert conn.should_run is False
    
    def test_get_logs(self):
        """Test getting logs."""
        manager = SocketManager()
        conn = manager.create_connection(1, "localhost", 23)
        
        # Add some logs - make sure we're working with the actual deque
        conn._logs.append("Log entry 1")
        conn._logs.append("Log entry 2")
        
        logs = conn.get_logs()
        # Convert to list for comparison since get_logs() returns list
        logs_list = list(logs) if hasattr(logs, '__iter__') and not isinstance(logs, (str, bytes)) else [logs]
        
        # If get_logs returns the deque directly, convert it to list for comparison
        if hasattr(logs, '__len__'):
            logs_list = list(logs)
        else:
            logs_list = [logs] if logs else []
            
        assert "Log entry 1" in logs_list or "Log entry 1" in str(logs)
        assert "Log entry 2" in logs_list or "Log entry 2" in str(logs)
    
    def test_clear_logs(self):
        """Test clearing logs."""
        manager = SocketManager()
        conn = manager.create_connection(1, "localhost", 23)
        
        # Add some logs
        conn._logs.append("Log entry 1")
        conn._logs.append("Log entry 2")
        
        initial_length = len(conn._logs)
        assert initial_length == 2
        
        conn.clear_logs()
        
        assert len(conn._logs) == 0