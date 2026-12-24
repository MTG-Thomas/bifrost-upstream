"""Real-Postgres checks for bounded logical storage snapshots."""

from unittest.mock import patch
from uuid import uuid4

import pytest
import pytest_asyncio
from sqlalchemy import delete, select

from src.models.orm.file_metadata import FileMetadata
from src.models.orm.organizations import Organization
from src.models.orm.solutions import Solution
from src.models.orm.tables import Document, Table
from src.models.orm.usage_metering import FileStorageDaily, TableStorageDaily


class _DbContext:
    def __init__(self, session):
        self.session = session

    async def __aenter__(self):
        return self.session

    async def __aexit__(self, *_args):
        return False


@pytest_asyncio.fixture
async def committed_scopes(async_session_factory):
    """Two organizations and a solution to commit rows under, removed afterwards.

    The solution's table is global, so every other test would see it."""
    org_one, org_two, solution_id = uuid4(), uuid4(), uuid4()
    yield org_one, org_two, solution_id
    async with async_session_factory() as session:
        for model in (TableStorageDaily, FileStorageDaily, FileMetadata, Table):
            await session.execute(
                delete(model).where(
                    model.organization_id.in_((org_one, org_two)) | (model.solution_id == solution_id)
                )
            )
        await session.execute(delete(Solution).where(Solution.id == solution_id))
        await session.execute(delete(Organization).where(Organization.id.in_((org_one, org_two))))
        await session.commit()


@pytest.mark.asyncio
async def test_snapshot_keeps_table_and_file_scopes_separate(db_session, committed_scopes):
    from src.jobs.schedulers.usage_storage_snapshot import refresh_usage_storage_daily

    org_one, org_two, solution_id = committed_scopes
    table_one = Table(id=uuid4(), name="same-name", organization_id=org_one)
    table_two = Table(id=uuid4(), name="same-name-other-org", organization_id=org_two)
    solution_table = Table(
        id=uuid4(), name="solution-table", organization_id=None, solution_id=solution_id
    )
    db_session.add_all(
        [
            Organization(id=org_one, name="Org one", created_by="test"),
            Organization(id=org_two, name="Org two", created_by="test"),
            Solution(
                id=solution_id,
                slug="solution-one",
                name="Solution one",
                organization_id=org_one,
            ),
        ]
    )
    await db_session.flush()
    db_session.add_all(
        [
            table_one,
            table_two,
            solution_table,
            Document(table_id=table_one.id, id="one", data={"body": "abc"}),
            Document(table_id=table_two.id, id="one", data={"body": "defgh"}),
            Document(table_id=solution_table.id, id="one", data={"body": "solution"}),
            FileMetadata(
                organization_id=org_one,
                location="uploads",
                path="one.txt",
                s3_key="one",
                size_bytes=3,
            ),
            FileMetadata(
                organization_id=org_two,
                location="uploads",
                path="one.txt",
                s3_key="two",
                size_bytes=5,
            ),
            FileMetadata(
                organization_id=None,
                solution_id=solution_id,
                location="uploads",
                path="solution.txt",
                s3_key="solution",
                size_bytes=7,
            ),
            FileMetadata(
                organization_id=org_one,
                solution_id=solution_id,
                location="uploads",
                path="second.txt",
                s3_key="second",
                size_bytes=4,
            ),
        ]
    )
    await db_session.commit()

    with patch(
        "src.jobs.schedulers.usage_storage_snapshot.get_db_context",
        return_value=_DbContext(db_session),
    ):
        result = await refresh_usage_storage_daily()

    assert result["tables"] == 3
    assert result["files"] == 3
    tables = (await db_session.execute(select(TableStorageDaily))).scalars().all()
    assert {row.organization_id for row in tables} == {org_one, org_two}
    assert all(row.document_count == 1 and row.logical_bytes > 0 for row in tables)
    assert (
        next(row for row in tables if row.solution_id == solution_id).organization_id
        == org_one
    )
    files = (await db_session.execute(select(FileStorageDaily))).scalars().all()
    assert {(row.organization_id, row.logical_bytes) for row in files} == {
        (org_one, 3),
        (org_two, 5),
        (org_one, 11),
    }
    assert (
        next(row for row in files if row.solution_id == solution_id).organization_id
        == org_one
    )
