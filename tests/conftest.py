"""Test configuration and fixtures."""
import pytest
from unittest.mock import Mock, patch

@pytest.fixture
def mock_socket():
    """Mock socket for testing."""
    with patch('socket.socket') as mock_sock:
        mock_instance = Mock()
        mock_sock.return_value = mock_instance
        yield mock_instance

@pytest.fixture
def event_loop():
    """Create an instance of the default event loop for each test case."""
    import asyncio
    loop = asyncio.get_event_loop_policy().new_event_loop()
    yield loop
    loop.close()