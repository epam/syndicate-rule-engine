"""
Handlers for reports.

This module contains handlers for reports endpoints.
"""

from .compliance_handler import ComplianceReportHandler
from .dashboard_handler import DashboardReportHandler
from .details_handler import DetailedReportHandler
from .digest_handler import DigestReportHandler
from .errors_handler import ErrorsReportHandler
from .findings_handler import FindingsReportHandler
from .high_level_reports_handler import HighLevelReportsHandler
from .push_handler import SiemPushHandler
from .questionnaire_handler import QuestionnaireHandler
from .raw_report_handler import RawReportHandler
from .rbac_report_handler import RbacReportHandler
from .report_status_handler import ReportStatusHandlerHandler
from .resource_report_handler import ResourceReportHandler
from .rules_handler import JobsRulesHandler
from .workloads_graph_handler import WorkloadsGraphHandler
from .workloads_report_handler import WorkloadsReportHandler


__all__ = (
    "DashboardReportHandler",
    "DetailedReportHandler",
    "DigestReportHandler",
    "FindingsReportHandler",
    "ComplianceReportHandler",
    "QuestionnaireHandler",
    "ErrorsReportHandler",
    "ResourceReportHandler",
    "JobsRulesHandler",
    "RawReportHandler",
    "RbacReportHandler",
    "HighLevelReportsHandler",
    "ReportStatusHandlerHandler",
    "SiemPushHandler",
    "WorkloadsGraphHandler",
    "WorkloadsReportHandler",
)
