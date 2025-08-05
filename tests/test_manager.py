"""Tests for SocketManager class."""
import pytest
from unittest.mock import Mock, patch
from sockman import SocketManager

class TestSocketManager:
    """Test SocketManager functionality."""
    
    def test_create_connection(self):
        """Test creating a new connection."""
        manager = SocketManager()
        conn = manager.create_connection(1, "localhost", 23)
        
        assert conn.id == 1
        assert conn.host == "localhost"
        assert conn.port == 23
        assert 1 in manager.pool
        assert manager.pool[1] == conn
    
    def test_create_duplicate_connection(self):
        """Test creating duplicate connection raises ValueError."""
        manager = SocketManager()
        manager.create_connection(1, "localhost", 23)
        
        # This should raise ValueError
        with pytest.raises(ValueError, match="Connection with ID 1 already exists"):
            manager.create_connection(1, "localhost", 23)
    
    def test_delete_existing_connection(self):
        """Test deleting an existing connection."""
        manager = SocketManager()
        conn = manager.create_connection(1, "localhost", 23)
        
        # Mock disconnect to avoid actual socket operations
        with patch.object(conn, 'disconnect') as mock_disconnect:
            result = manager.delete_connection(1)
            
            assert result is True
            assert 1 not in manager.pool
            mock_disconnect.assert_called_once()
    
    def test_delete_nonexistent_connection(self):
        """Test deleting a non-existent connection."""
        manager = SocketManager()
        result = manager.delete_connection(999)
        assert result is False
    
    def test_get_connection(self):
        """Test getting connection by ID."""
        manager = SocketManager()
        created_conn = manager.create_connection(1, "localhost", 23)
        
        retrieved_conn = manager.get_connection(1)
        assert retrieved_conn == created_conn
        
        # Test getting non-existent connection
        none_conn = manager.get_connection(999)
        assert none_conn is None
    
    def test_multiple_connections(self):
        """Test managing multiple connections."""
        manager = SocketManager()
        
        # Create multiple connections
        conn1 = manager.create_connection(1, "host1", 23)
        conn2 = manager.create_connection(2, "host2", 24)
        conn3 = manager.create_connection(3, "host3", 25)
        
        # Verify all connections exist
        assert len(manager.pool) == 3
        assert manager.pool[1] == conn1
        assert manager.pool[2] == conn2
        assert manager.pool[3] == conn3
        
        # Delete one connection
        with patch.object(conn1, 'disconnect') as mock_disconnect:
            manager.delete_connection(1)
            
            assert len(manager.pool) == 2
            assert 1 not in manager.pool
            mock_disconnect.assert_called_once()