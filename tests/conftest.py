"""Shared Pytest fixtures for EventReforge Temporal integration tests."""

import pytest
from temporalio.testing import WorkflowEnvironment


@pytest.fixture(scope="session")
async def temporal_env():
    """Start a single real local Temporal Server 1.32.3 instance for the test session."""
    async with await WorkflowEnvironment.start_local() as env:
        yield env
