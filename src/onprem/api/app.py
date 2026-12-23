import inspect
import re
from http import HTTPStatus
from typing import Callable

from bottle import Bottle, HTTPResponse, request

from helpers import RequestContext
from helpers.constants import Env, LambdaName
from helpers.lambda_response import (
    LambdaResponse,
    ResponseFactory,
    SREException,
)
from helpers.log_helper import get_logger
from lambdas.api_handler.handler import lambda_handler as api_handler_lambda
from lambdas.configuration_api_handler.handler import (
    lambda_handler as configuration_api_handler_lambda,
)
from lambdas.report_generator.handler import (
    lambda_handler as report_generator_lambda,
)
from onprem.api.client_ip import (
    parse_trusted_proxy_cidrs,
    resolve_client_ip,
)
from services import SERVICE_PROVIDER
from services.clients.mongo_ssm_auth_client import UNAUTHORIZED_MESSAGE
from validators import registry

_LOG = get_logger(__name__)


def normalize_query_parameters(query_items):
    """
    Normalize query parameters to handle multiple values for the same parameter.
    
    When multiple values are provided for the same query parameter 
    (like ?tag=value1&tag=value2), this function ensures all values are 
    captured instead of only keeping the last one.
    
    :param query_items: Query items from request (e.g., request.query from Bottle framework)
    :return: Dict where keys with single values remain as strings, 
             and keys with multiple values become lists of strings.
    """
    result = {}
    
    if hasattr(query_items, 'allitems'):
        items = query_items.allitems()
    elif hasattr(query_items, 'items'):
        items = query_items.items()
    else:
        items = query_items
    
    for key, value in items:
        if key in result:
            existing = result[key]
            if isinstance(existing, list):
                existing.append(value)
            else:
                result[key] = [existing, value]
        else:
            result[key] = value
    
    return result


class AuthPlugin:
    """
    Authenticates the user
    """
    __slots__ = 'name',

    def __init__(self):
        self.name = 'sre-auth'

    @staticmethod
    def get_token_from_header(header: str) -> str | None:
        if not header or not isinstance(header, str):
            return
        parts = header.split()
        if len(parts) == 1:
            return parts[0]
        if len(parts) == 2 and parts[0].lower() == 'bearer':
            return parts[1]

    @staticmethod
    def _to_bottle_resp(resp: LambdaResponse) -> HTTPResponse:
        built = resp.build()
        return HTTPResponse(
            body=built['body'],
            status=built['statusCode'],
            headers=built['headers']
        )

    def __call__(self, callback: Callable):
        def wrapper(*args, **kwargs):
            _LOG.info('Checking whether request is authorized in AuthPlugin')
            header = (request.headers.get('Authorization') or
                      request.headers.get('authorization'))
            token = self.get_token_from_header(header)

            if not token:
                _LOG.warning('Token not found in header')
                resp = ResponseFactory(HTTPStatus.UNAUTHORIZED).message(
                    UNAUTHORIZED_MESSAGE
                )
                return self._to_bottle_resp(resp)

            try:
                decoded = SERVICE_PROVIDER.onprem_users_client.decode_token(
                    token
                )
            except SREException as e:
                return self._to_bottle_resp(e.response)

            _LOG.info('Token decoded successfully')
            sign = inspect.signature(callback)
            if 'decoded_token' in sign.parameters:
                _LOG.debug('Expanding callback with decoded token')
                kwargs['decoded_token'] = decoded
            return callback(*args, **kwargs)

        return wrapper


class OnPremApiBuilder:
    dynamic_resource_regex = re.compile(r'([^{/]+)(?=})')
    lambda_name_to_handler = {
        LambdaName.API_HANDLER: api_handler_lambda,
        LambdaName.CONFIGURATION_API_HANDLER: configuration_api_handler_lambda,
        LambdaName.REPORT_GENERATOR: report_generator_lambda,
    }
    __slots__ = (
        '_endpoint_to_lambda',
        '_stage',
        '_trusted_proxy_networks',
    )

    def __init__(self, stage: str = 'caas'):
        self._endpoint_to_lambda = {}
        self._stage = stage.strip('/')
        self._trusted_proxy_networks = parse_trusted_proxy_cidrs(
            Env.TRUSTED_PROXY_CIDRS.get() or ''
        )

    @staticmethod
    def _build_generic_error_handler(code: HTTPStatus) -> Callable:
        """
        Builds a generic callback that handles a specific error code
        :param code:
        :return:
        """
        def f(error):
            return '{"message":"%s"}' % code.phrase
        return f

    def _register_errors(self, application: Bottle) -> None:
        for code in (HTTPStatus.NOT_FOUND, HTTPStatus.INTERNAL_SERVER_ERROR):
            application.error_handler[code.value] = self._build_generic_error_handler(code)

    @staticmethod
    def _add_hooks(application: Bottle) -> None:
        @application.hook('before_request')
        def strip_path():
            """
            Our endpoints do not depend on trailing slashes. Api gw treats
            /one and /one/ as equal
            :return:
            """
            request.environ['PATH_INFO'] = request.environ['PATH_INFO'].rstrip(
                '/'
            )

    def build(self) -> Bottle:
        self._endpoint_to_lambda.clear()
        app = Bottle()
        self._add_hooks(app)

        sre_app = Bottle()
        self._register_errors(sre_app)
        auth_plugin = (AuthPlugin(), )
        for info in registry.iter_all():
            params = dict(
                path=self.to_bottle_route(info.path),
                method=info.method.value,
                callback=self._callback
            )
            if info.auth:
                params.update(apply=auth_plugin)
            self._endpoint_to_lambda[(params['path'], params['method'])] = info.lambda_name
            sre_app.route(**params)

        app.mount(f'/{self._stage}/', sre_app)
        return app

    @classmethod
    def to_bottle_route(cls, resource: str) -> str:
        """
        Returns a proxied resource path, compatible with Bottle.
        >>> OnPremApiBuilder.to_bottle_route('/path/{id}')
        '/path/<id>'
        >>> OnPremApiBuilder.to_bottle_route('/some/data/{test}')
        /some/data/<test>
        :return: str
        """
        for match in re.finditer(cls.dynamic_resource_regex, resource):
            suffix = resource[match.end() + 1:]
            resource = resource[:match.start() - 1]
            path_input = match.group()
            path_input = path_input.strip('{+')
            resource += f'<{path_input}>' + suffix
        return resource

    def _resolve_route_rule(self, route_rule: str) -> str:
        stage_prefix = f'/{self._stage}'
        if route_rule.startswith(stage_prefix):
            return route_rule[len(stage_prefix):] or '/'
        return route_rule

    def _callback(self, decoded_token: dict | None = None, **path_params):
        method = request.method
        path = self._resolve_route_rule(request.route.rule)
        ln = self._endpoint_to_lambda[(path, method)]
        handler = self.lambda_name_to_handler.get(ln)
        if not handler:
            resp = ResponseFactory(HTTPStatus.NOT_FOUND).default().build()
            return HTTPResponse(
                status=resp['statusCode'],
                body=resp['body'],
                headers=resp['headers']
            )
        source_ip = resolve_client_ip(
            request.environ.get('REMOTE_ADDR'),
            request.headers.get('X-Forwarded-For'),
            self._trusted_proxy_networks,
        )

        event = {
            'httpMethod': request.method,
            'path': request.path,
            'headers': dict(request.headers),
            'requestContext': {
                'stage': self._stage,
                'resourcePath': path.replace('<', '{').replace('>', '}').replace('proxy', 'proxy+'),  # kludge
                'path': request.fullpath,
                'identity': {'sourceIp': source_ip},
            },
            'pathParameters': path_params
        }
        if decoded_token:
            event['requestContext']['authorizer'] = {
                'claims': {
                    'cognito:username': decoded_token.get('cognito:username'),
                    'sub': decoded_token.get('sub'),
                    'custom:customer': decoded_token.get('custom:customer'),
                    'custom:role': decoded_token.get('custom:role'),
                    'custom:tenants': decoded_token.get('custom:tenants') or ''
                }
            }

        event['queryStringParameters'] = normalize_query_parameters(request.query)
        if method != 'GET':
            event['body'] = request.body.read().decode()
            event['isBase64Encoded'] = False

        _LOG.info(f'Handling request: {request.method}:{request.path}')
        response = handler(event, RequestContext())
        _LOG.info('Request was handled. Returning response')

        return HTTPResponse(
            body=response['body'],
            status=response['statusCode'],
            headers=response['headers']
        )


def make_app():
    """
    Creates a Bottle application with all routes and handlers.
    :return: Bottle application
    """
    return OnPremApiBuilder('caas').build()
