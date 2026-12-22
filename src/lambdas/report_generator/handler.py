from functools import cached_property

from handlers.reports import (
    ComplianceReportHandler,
    DashboardReportHandler,
    DetailedReportHandler,
    DigestReportHandler,
    ErrorsReportHandler,
    FindingsReportHandler,
    HighLevelReportsHandler,
    JobsRulesHandler,
    QuestionnaireHandler,
    RawReportHandler,
    RbacReportHandler,
    ResourceReportHandler,
    SiemPushHandler,
    WorkloadsGraphHandler,
    WorkloadsReportHandler,
)
from handlers.reports.top_violations_report_handler import TopViolationsReportHandler
from helpers.log_helper import get_logger
from services.abs_lambda import (
    ApiEventProcessorLambdaHandler,
    ApiGatewayEventProcessor,
    CheckPermissionEventProcessor,
    ExpandEnvironmentEventProcessor,
    InputSanitizationEventProcessor,
    RestrictCustomerEventProcessor,
    RestrictTenantEventProcessor,
)
from validators.registry import permissions_mapping, sanitization_exemptions


_LOG = get_logger(__name__)


class ReportGenerator(ApiEventProcessorLambdaHandler):
    processors = (
        ExpandEnvironmentEventProcessor.build(),
        ApiGatewayEventProcessor(permissions_mapping),
        InputSanitizationEventProcessor(sanitization_exemptions),
        RestrictCustomerEventProcessor.build(),
        CheckPermissionEventProcessor.build(),
        RestrictTenantEventProcessor.build()
    )
    handlers = (
        ComplianceReportHandler,
        DashboardReportHandler,
        QuestionnaireHandler,
        ResourceReportHandler,
        RbacReportHandler,
        WorkloadsReportHandler,
        WorkloadsGraphHandler,
        JobsRulesHandler,
        DetailedReportHandler,
        DigestReportHandler,
        ErrorsReportHandler,
        SiemPushHandler,
        FindingsReportHandler,
        RawReportHandler,
        HighLevelReportsHandler,
        TopViolationsReportHandler,
    )

    @cached_property
    def mapping(self):
        res = {}
        for h in self.handlers:
            res.update(h.build().mapping)
        return res


REPORT_GENERATOR = ReportGenerator()


def lambda_handler(event, context):
    return REPORT_GENERATOR.lambda_handler(event=event, context=context)
