#  Copyright 2025 Collate
#  Licensed under the Collate Community License, Version 1.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#  https://github.com/open-metadata/OpenMetadata/blob/main/ingestion/LICENSE
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
"""
Test PowerBI dashboard usage ingestion built on the admin activity events API.
"""

from datetime import datetime, timezone
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest

from metadata.generated.schema.entity.data.dashboard import Dashboard
from metadata.generated.schema.metadataIngestion.workflow import (
    OpenMetadataWorkflowConfig,
)
from metadata.generated.schema.type.entityReference import EntityReference
from metadata.ingestion.ometa.ometa_api import OpenMetadata
from metadata.ingestion.source.dashboard.dashboard_service import DashboardUsage
from metadata.ingestion.source.dashboard.powerbi.metadata import PowerbiSource
from metadata.ingestion.source.dashboard.powerbi.models import (
    PowerBIActivityEvent,
    PowerBIReport,
)
from metadata.utils import fqn

MOCK_JWT = (
    "eyJraWQiOiJHYjM4OWEtOWY3Ni1nZGpzLWE5MmotMDI0MmJrOTQzNTYiLCJ0eXAiOiJKV1QiLCJhbGc"
    "iOiJSUzI1NiJ9.eyJzdWIiOiJhZG1pbiIsImlzQm90IjpmYWxzZSwiaXNzIjoib3Blbi1tZXRhZGF0YS5vcmciLCJpYXQiOjE"
    "2NjM5Mzg0NjIsImVtYWlsIjoiYWRtaW5Ab3Blbm1ldGFkYXRhLm9yZyJ9.tS8um_5DKu7HgzGBzS1VTA5uUjKWOCU0B_j08WXB"
    "iEC0mr0zNREkqVfwFDD-d24HlNEbrqioLsBuFRiwIWKc1m_ZlVQbG7P36RUxhuv2vbSp80FKyNM-Tj93FDzq91jsyNmsQhyNv_fN"
    "r3TXfzzSPjHt8Go0FMMP66weoKMgW2PbXlhVKwEuXUHyakLLzewm9UMeQaEiRzhiTMU3UkLXcKbYEJJvfNFcLwSl9W8JCO_l0Yj3u"
    "d-qt_nQYEZwqW6u5nfdQllN133iikV4fM5QZsMCnm8Rq1mvLR0y9bmJiD7fwM1tmJ791TUWqmKaTnP49U493VanKpUAfzIiOiIbhg"
)

MOCK_CONFIG = {
    "source": {
        "type": "powerbi",
        "serviceName": "test_powerbi",
        "serviceConnection": {
            "config": {
                "type": "PowerBI",
                "clientId": "client_id",
                "clientSecret": "secret",
                "tenantId": "tenant_id",
                "useAdminApis": True,
            },
        },
        "sourceConfig": {
            "config": {
                "type": "DashboardMetadata",
                "includeUsage": True,
            }
        },
    },
    "sink": {"type": "metadata-rest", "config": {}},
    "workflowConfig": {
        "openMetadataServerConfig": {
            "hostPort": "http://localhost:8585/api",
            "authProvider": "openmetadata",
            "enableVersionValidation": False,
            "securityConfig": {"jwtToken": MOCK_JWT},
        },
    },
}


@pytest.fixture
def powerbi_source():
    with patch(
        "metadata.ingestion.source.dashboard.powerbi.connection.get_connection",
        return_value=MagicMock(),
    ), patch(
        "metadata.ingestion.source.dashboard.dashboard_service."
        "DashboardServiceSource.test_connection",
        return_value=None,
    ):
        config = OpenMetadataWorkflowConfig.model_validate(MOCK_CONFIG)
        source = PowerbiSource.create(
            MOCK_CONFIG["source"],
            OpenMetadata(config.workflowConfig.openMetadataServerConfig),
        )
    return source


def _event(activity, creation, report_id=None, dashboard_id=None):
    return PowerBIActivityEvent(
        Activity=activity,
        CreationTime=creation,
        ReportId=report_id,
        DashboardId=dashboard_id,
    )


def test_compute_activity_usage_aggregates_only_view_events(powerbi_source):
    when = datetime(2024, 1, 1, 10, 0, 0, tzinfo=timezone.utc)
    events = [
        _event("ViewReport", when, report_id="r1"),
        _event("ViewReport", when, report_id="r1"),
        _event("ViewDashboard", when, dashboard_id="d1"),
        _event("EditReport", when, report_id="r1"),
        _event("ViewReport", when, report_id=None, dashboard_id=None),
    ]
    powerbi_source.client = MagicMock()
    powerbi_source.client.api_client.get_activity_events.return_value = events

    usage = powerbi_source._compute_activity_usage()

    assert usage == {"r1": {"2024-01-01": 2}, "d1": {"2024-01-01": 1}}


def test_yield_dashboard_usage_skips_when_include_usage_disabled(powerbi_source):
    powerbi_source.source_config.includeUsage = False

    result = list(
        powerbi_source.yield_dashboard_usage(PowerBIReport(id="r1", name="r1"))
    )

    assert result == []


def test_yield_dashboard_usage_skips_without_admin_apis(powerbi_source):
    powerbi_source.source_config.includeUsage = True
    powerbi_source.service_connection.useAdminApis = False

    result = list(
        powerbi_source.yield_dashboard_usage(PowerBIReport(id="r1", name="r1"))
    )

    assert result == []


def test_yield_dashboard_usage_emits_per_day_counts(powerbi_source):
    powerbi_source.source_config.includeUsage = True
    powerbi_source.service_connection.useAdminApis = True
    powerbi_source._activity_usage = {"r1": {"2024-01-01": 5}}

    context = MagicMock()
    context.dashboard = "report_1"
    context.dashboard_service = "test_powerbi"
    powerbi_source.context = MagicMock()
    powerbi_source.context.get.return_value = context

    dashboard_entity = Dashboard(
        id=uuid4(),
        name="report_1",
        service=EntityReference(id=uuid4(), type="dashboardService"),
        fullyQualifiedName="test_powerbi.report_1",
    )
    powerbi_source.metadata = MagicMock()
    powerbi_source.metadata.get_by_name.return_value = dashboard_entity

    with patch.object(fqn, "build", return_value="test_powerbi.report_1"):
        results = list(
            powerbi_source.yield_dashboard_usage(
                PowerBIReport(id="r1", name="report_1")
            )
        )

    assert len(results) == 1
    assert results[0].right is not None
    assert isinstance(results[0].right, DashboardUsage)
    assert results[0].right.usage.count == 5


def test_yield_dashboard_usage_no_events_for_dashboard(powerbi_source):
    powerbi_source.source_config.includeUsage = True
    powerbi_source.service_connection.useAdminApis = True
    powerbi_source._activity_usage = {"other": {"2024-01-01": 3}}

    context = MagicMock()
    context.dashboard = "report_1"
    context.dashboard_service = "test_powerbi"
    powerbi_source.context = MagicMock()
    powerbi_source.context.get.return_value = context

    result = list(
        powerbi_source.yield_dashboard_usage(PowerBIReport(id="r1", name="report_1"))
    )

    assert result == []
