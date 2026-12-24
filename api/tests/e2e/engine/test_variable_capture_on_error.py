"""
Test variable capture during workflow exceptions.
"""

import pytest
from src.sdk.decorators import workflow
from src.services.execution.engine import execute, ExecutionRequest, ExecutionStatus
from src.sdk.context import Caller, Organization


class TestVariableCaptureOnError:
    """Test that variables are captured when workflows raise exceptions"""

    @pytest.mark.asyncio
    async def test_variables_captured_on_exception(self):
        """Test that local variables are captured when a workflow raises an exception"""

        @workflow(
            name="failing_workflow_with_vars",
            description="Workflow that fails after creating local variables",
            category="test"
        )
        async def failing_workflow(context):
            """Workflow that creates variables then fails"""
            user_name = "John Doe"
            user_age = 30
            settings = {"theme": "dark", "notifications": True}
            counter = 42

            raise ValueError(f"Something went wrong! {user_name} {user_age} {settings} {counter}")

        # Execute workflow and expect failure
        request = ExecutionRequest(
            execution_id="test-exec-123",
            caller=Caller(user_id="test-user", email="test@example.com", name="Test User"),
            organization=Organization(id="test-org", name="Test Org"),
            name="failing_workflow_with_vars",
            parameters={},
            func=failing_workflow
        )

        result = await execute(request)

        # Verify execution failed
        assert result.status == ExecutionStatus.FAILED
        assert result.error_type == "ValueError"
        assert "Something went wrong!" in result.error_message

        # Verify variables were captured despite the exception
        assert result.variables is not None
        assert "user_name" in result.variables
        assert result.variables["user_name"] == "John Doe"
        assert "user_age" in result.variables
        assert result.variables["user_age"] == 30
        assert "settings" in result.variables
        assert result.variables["settings"] == {"theme": "dark", "notifications": True}
        assert "counter" in result.variables
        assert result.variables["counter"] == 42

    @pytest.mark.asyncio
    async def test_variables_captured_on_async_exception(self):
        """Test that variables are captured when an async operation fails"""

        @workflow(
            name="async_failing_workflow",
            description="Workflow that fails during async operation",
            category="test"
        )
        async def async_failing_workflow(context):
            """Workflow with async operations that fails"""
            import asyncio

            data = {"id": 123, "name": "Test"}
            status = "processing"
            attempt = 1

            await asyncio.sleep(0.01)

            # Capture must report these later values
            attempt += 1
            status = status.replace("processing", "failed")

            raise RuntimeError(f"Async operation failed: {data} {status} {attempt}")

        # Execute workflow
        request = ExecutionRequest(
            execution_id="test-exec-456",
            caller=Caller(user_id="test-user", email="test@example.com", name="Test User"),
            organization=Organization(id="test-org", name="Test Org"),
            name="async_failing_workflow",
            parameters={},
            func=async_failing_workflow
        )

        result = await execute(request)

        # Verify execution failed
        assert result.status == ExecutionStatus.FAILED
        assert result.error_type == "RuntimeError"
        assert "Async operation failed" in result.error_message

        # Verify variables were captured with their latest values
        assert result.variables is not None
        assert "data" in result.variables
        assert result.variables["data"] == {"id": 123, "name": "Test"}
        assert "status" in result.variables
        assert result.variables["status"] == "failed"  # Updated value
        assert "attempt" in result.variables
        assert result.variables["attempt"] == 2  # Updated value

    @pytest.mark.asyncio
    async def test_attribute_error_captures_dict_variable(self):
        """Test the exact scenario: accessing dict as object attribute"""

        @workflow(
            name="dict_attribute_error_workflow",
            description="Workflow that fails with AttributeError on dict",
            category="test"
        )
        async def dict_attribute_workflow(context):
            """Simulates the oauth.get_token() scenario"""
            # Simulate oauth response as dict
            oauth_response = {
                "access_token": "test_token_123",
                "expires_in": 3600
            }

            url = "https://graph.microsoft.com/v1.0/users"
            headers = {"Authorization": f"Bearer {oauth_response.access_token}"}

            return {"url": url, "headers": headers}

        # Execute workflow
        request = ExecutionRequest(
            execution_id="test-exec-attr",
            caller=Caller(user_id="test-user", email="test@example.com", name="Test User"),
            organization=Organization(id="test-org", name="Test Org"),
            name="dict_attribute_error_workflow",
            parameters={},
            func=dict_attribute_workflow
        )

        result = await execute(request)

        # Verify execution failed with AttributeError
        assert result.status == ExecutionStatus.FAILED
        assert result.error_type == "AttributeError"

        # Verify variables were captured
        assert result.variables is not None
        assert "oauth_response" in result.variables
        assert result.variables["oauth_response"] == {
            "access_token": "test_token_123",
            "expires_in": 3600
        }
        assert "url" in result.variables
        assert result.variables["url"] == "https://graph.microsoft.com/v1.0/users"
        # Note: headers might not be captured since the error happens on that line
