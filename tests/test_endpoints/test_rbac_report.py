import io
from datetime import UTC, datetime
from urllib.parse import unquote

import openpyxl
import pytest
import requests

from helpers.constants import K8S_RBAC_RESOURCE_TYPES, Cloud, JobType
from services import SP
from services.reports_bucket import PlatformReportsBucketKeysBuilder
from services.sharding import ShardPart, ShardsCollectionFactory, ShardsS3IO

RULE = 'ecc-k8s-001-cluster_role_wildcard'


@pytest.fixture()
def rbac_job(k8s_platform, create_k8s_platform_job):
    job = create_k8s_platform_job(k8s_platform, datetime.now(UTC))
    job.save()
    return job


@pytest.fixture()
def rbac_collection(k8s_platform, rbac_job):
    collection = ShardsCollectionFactory.from_cloud(Cloud.KUBERNETES)
    collection.put_parts(
        [
            ShardPart(
                policy=RULE,
                location='global',
                resources=[
                    {
                        'metadata': {'name': 'super', 'uid': 'super'},
                        'rules': [
                            {
                                'api_groups': ['*'],
                                'resources': ['*'],
                                'verbs': ['*'],
                            }
                        ],
                    }
                ],
            )
        ]
    )
    collection.meta = {
        RULE: {
            'resource': 'k8s.cluster-role',
            'description': 'Minimize wildcard use',
        }
    }
    collection.io = ShardsS3IO(
        bucket=SP.environment_service.default_reports_bucket_name(),
        key=PlatformReportsBucketKeysBuilder(k8s_platform).job_result(
            rbac_job
        ),
        client=SP.s3,
    )
    collection.write_all()

    latest = ShardsCollectionFactory.from_cloud(Cloud.KUBERNETES)
    latest.io = ShardsS3IO(
        bucket=SP.environment_service.default_reports_bucket_name(),
        key=PlatformReportsBucketKeysBuilder(k8s_platform).latest_key(),
        client=SP.s3,
    )
    latest.meta = collection.meta
    latest.write_meta()
    return collection


@pytest.fixture()
def rbac_snapshot(k8s_platform, rbac_job):
    keys = PlatformReportsBucketKeysBuilder(k8s_platform)
    inventory = {
        resource_type: [] for resource_type in K8S_RBAC_RESOURCE_TYPES
    }
    inventory['k8s.cluster-role'] = [
        {
            'metadata': {'name': 'super', 'uid': 'super'},
            'rules': [
                {'api_groups': ['*'], 'resources': ['*'], 'verbs': ['*']}
            ],
        }
    ]
    inventory['k8s.cluster-role-binding'] = [
        {
            'metadata': {'name': 'crb', 'uid': 'crb'},
            'role_ref': {'kind': 'ClusterRole', 'name': 'super'},
            'subjects': [
                {'kind': 'ServiceAccount', 'name': 'app', 'namespace': 'team'}
            ],
        }
    ]
    inventory['k8s.pod'] = [
        {
            'metadata': {'name': 'app-pod', 'namespace': 'team', 'uid': 'p'},
            'spec': {'service_account_name': 'app'},
        }
    ]
    resource_types = {}
    for resource_type, resources in inventory.items():
        key = keys.rbac_inventory_snapshot_resource_key(
            rbac_job, resource_type
        )
        SP.s3.gz_put_json(
            bucket=SP.environment_service.default_reports_bucket_name(),
            key=key,
            obj=resources,
        )
        resource_types[resource_type] = {'key': key, 'complete': True}
    manifest = {
        'schema_version': 1,
        'platform_id': k8s_platform.id,
        'job_id': rbac_job.id,
        'complete': True,
        'resource_types': resource_types,
    }
    SP.s3.gz_put_json(
        bucket=SP.environment_service.default_reports_bucket_name(),
        key=keys.rbac_inventory_snapshot_manifest_key(rbac_job),
        obj=manifest,
    )
    return manifest


@pytest.fixture()
def rbac_latest_pair(k8s_platform, rbac_job, rbac_collection, rbac_snapshot):
    keys = PlatformReportsBucketKeysBuilder(k8s_platform)
    SP.s3.gz_put_json(
        bucket=SP.environment_service.default_reports_bucket_name(),
        key=keys.latest_rbac_manifest_key(),
        obj={'job_id': rbac_job.id, 'published_at': '2026-01-01T00:00:00Z'},
    )


@pytest.fixture()
def rbac_empty_latest_pair(k8s_platform, rbac_job, rbac_collection):
    keys = PlatformReportsBucketKeysBuilder(k8s_platform)
    resource_types = {}
    for resource_type in K8S_RBAC_RESOURCE_TYPES:
        key = keys.rbac_inventory_snapshot_resource_key(
            rbac_job, resource_type
        )
        SP.s3.gz_put_json(
            bucket=SP.environment_service.default_reports_bucket_name(),
            key=key,
            obj=[],
        )
        resource_types[resource_type] = {'key': key, 'complete': True}
    SP.s3.gz_put_json(
        bucket=SP.environment_service.default_reports_bucket_name(),
        key=keys.rbac_inventory_snapshot_manifest_key(rbac_job),
        obj={
            'platform_id': k8s_platform.id,
            'job_id': rbac_job.id,
            'complete': True,
            'resource_types': resource_types,
        },
    )
    SP.s3.gz_put_json(
        bucket=SP.environment_service.default_reports_bucket_name(),
        key=keys.latest_rbac_manifest_key(),
        obj={'job_id': rbac_job.id, 'published_at': '2026-01-01T00:00:00Z'},
    )


def _url(platform, job_id=None, report_type='detailed'):
    if job_id:
        return f'/reports/rbac/{report_type}/jobs/{job_id}'
    return f'/reports/rbac/platforms/k8s/{platform.id}/{report_type}/latest'


def _sheets(content) -> dict[str, list[dict]]:
    """
    Downloads the report and returns the rows of each sheet as dicts keyed
    by the column headers
    """
    body = requests.get(content['url']).content
    book = openpyxl.load_workbook(io.BytesIO(body))
    result = {}
    for sheet in book.worksheets:
        if sheet.title in {'Introduction', 'RBAC'}:
            continue
        header, *rows = sheet.iter_rows(min_row=5, values_only=True)
        result[sheet.title] = [dict(zip(header, row)) for row in rows]
    return result


def test_rbac_report(
    sre_client,
    system_user_token,
    k8s_platform,
    rbac_job,
    rbac_latest_pair,
):
    resp = sre_client.request(
        _url(k8s_platform),
        auth=system_user_token,
        data={'customer_id': k8s_platform.customer},
    )
    assert resp.status_int == 200, resp.json
    content = resp.json['data']
    assert content['format'] == 'xlsx'
    assert content['platform_id'] == k8s_platform.id
    assert content['job_id'] == rbac_job.id
    assert 'warnings' not in content
    filename = f'rbac-detailed-platform-{k8s_platform.id}-latest.xlsx'
    assert filename in unquote(content['url'])
    [(sheet, [row])] = _sheets(content).items()
    assert sheet == 'ecc-k8s-001'
    assert row['Subject kind'] == 'ServiceAccount'
    assert row['Subject name'] == 'app'
    assert row['Effective namespace'] == 'cluster-wide'
    assert row['Pod names'] == 'app-pod'
    assert row['Binding name'] == 'crb'


def test_rbac_job_report_filename(
    sre_client,
    system_user_token,
    k8s_platform,
    rbac_job,
    rbac_collection,
    rbac_snapshot,
):
    resp = sre_client.request(
        _url(k8s_platform, rbac_job.id),
        auth=system_user_token,
        data={'customer_id': k8s_platform.customer},
    )
    assert resp.status_int == 200, resp.json
    content = resp.json['data']
    filename = (
        f'rbac-detailed-platform-{k8s_platform.id}-job-{rbac_job.id}.xlsx'
    )
    assert filename in unquote(content['url'])


def test_rbac_report_ignores_json_format(
    sre_client, system_user_token, k8s_platform, rbac_latest_pair
):
    resp = sre_client.request(
        _url(k8s_platform),
        auth=system_user_token,
        data={'customer_id': k8s_platform.customer, 'format': 'json'},
    )
    assert resp.status_int == 200, resp.json
    assert resp.json['data']['format'] == 'xlsx'


def test_rbac_report_empty_inventory(
    sre_client, system_user_token, k8s_platform, rbac_empty_latest_pair
):
    resp = sre_client.request(
        _url(k8s_platform),
        auth=system_user_token,
        data={'customer_id': k8s_platform.customer},
    )
    assert resp.status_int == 200
    content = resp.json['data']
    assert len(content['warnings']) == 1
    assert 'inventory' in content['warnings'][0]
    [[row]] = _sheets(content).values()
    assert row['Subject name'] == '(not bound)'


def test_rbac_report_not_found(sre_client, system_user_token, k8s_platform):
    resp = sre_client.request(
        '/reports/rbac/platforms/k8s/unknown/detailed/latest',
        auth=system_user_token,
        data={'customer_id': k8s_platform.customer},
    )
    assert resp.status_int == 404


def test_rbac_report_job_route(
    sre_client,
    system_user_token,
    k8s_platform,
    rbac_job,
    rbac_collection,
    rbac_snapshot,
):
    resp = sre_client.request(
        _url(k8s_platform, rbac_job.id),
        auth=system_user_token,
        data={'customer_id': k8s_platform.customer},
    )

    assert resp.status_int == 200, resp.json
    assert resp.json['data']['job_id'] == rbac_job.id


@pytest.mark.parametrize('job_route', (False, True), ids=('latest', 'job'))
def test_rbac_single_pane_report(
    sre_client,
    system_user_token,
    k8s_platform,
    rbac_job,
    rbac_latest_pair,
    job_route,
):
    resp = sre_client.request(
        _url(
            k8s_platform,
            rbac_job.id if job_route else None,
            report_type='summary',
        ),
        auth=system_user_token,
        data={'customer_id': k8s_platform.customer},
    )
    assert resp.status_int == 200, resp.json
    content = resp.json['data']
    assert content['format'] == 'xlsx'
    assert content['job_id'] == rbac_job.id
    report_suffix = f'job-{rbac_job.id}' if job_route else 'latest'
    expected_filename = (
        f'rbac-single-pane-platform-{k8s_platform.id}-{report_suffix}.xlsx'
    )
    assert expected_filename in unquote(content['url'])

    book = openpyxl.load_workbook(
        io.BytesIO(requests.get(content['url']).content)
    )
    sheet = book['Single Pane of Glass']
    headers = next(sheet.iter_rows(min_row=4, max_row=4, values_only=True))
    values = next(sheet.iter_rows(min_row=5, values_only=True))
    assert dict(zip(headers, values)) == {
        'Subject': 'team/app',
        'Type': 'SA',
        'Access': '🔥',
        'Scope': 'cluster-wide',
        'Roles': 'super',
    }


def test_rbac_report_job_not_found(
    sre_client, system_user_token, k8s_platform
):
    resp = sre_client.request(
        '/reports/rbac/detailed/jobs/unknown',
        auth=system_user_token,
        data={'customer_id': k8s_platform.customer},
    )
    assert resp.status_int == 404


def _rewrite_manifest(platform, job, update):
    keys = PlatformReportsBucketKeysBuilder(platform)
    bucket = SP.environment_service.default_reports_bucket_name()
    key = keys.rbac_inventory_snapshot_manifest_key(job)
    manifest = SP.report_service._get_gz_data(key)
    SP.s3.gz_put_json(bucket=bucket, key=key, obj=update(manifest))


def test_rbac_report_without_pods_is_partial(
    sre_client,
    system_user_token,
    k8s_platform,
    rbac_job,
    rbac_collection,
    rbac_snapshot,
):
    def drop_pods(manifest):
        manifest['complete'] = True
        manifest['resource_types']['k8s.pod'] = {
            'key': None,
            'complete': False,
        }
        return manifest

    _rewrite_manifest(k8s_platform, rbac_job, drop_pods)
    resp = sre_client.request(
        _url(k8s_platform, rbac_job.id),
        auth=system_user_token,
        data={'customer_id': k8s_platform.customer},
    )
    assert resp.status_int == 200, resp.json
    content = resp.json['data']
    [warning] = content['warnings']
    assert 'k8s.pod' in warning
    [[row]] = _sheets(content).values()
    assert row['Subject name'] == 'app'
    assert row['Pods'] == '-'
    assert row['Pod names'] == '-'


@pytest.mark.parametrize(
    'update',
    (
        lambda m: {
            **m,
            'resource_types': {
                **m['resource_types'],
                'k8s.role-binding': {'key': None, 'complete': False},
            },
        },
        lambda m: {**m, 'resource_types': None},
        lambda m: [m],
    ),
    ids=('missing-required-type', 'malformed-types', 'not-an-object'),
)
def test_rbac_report_invalid_snapshot_is_not_found(
    sre_client,
    system_user_token,
    k8s_platform,
    rbac_job,
    rbac_collection,
    rbac_snapshot,
    update,
):
    _rewrite_manifest(k8s_platform, rbac_job, update)
    resp = sre_client.request(
        _url(k8s_platform, rbac_job.id),
        auth=system_user_token,
        data={'customer_id': k8s_platform.customer},
    )
    assert resp.status_int == 404


def test_rbac_report_for_event_driven_job_is_not_found(
    sre_client, system_user_token, k8s_platform, rbac_job
):
    rbac_job.job_type = JobType.REACTIVE
    rbac_job.save()
    resp = sre_client.request(
        _url(k8s_platform, rbac_job.id),
        auth=system_user_token,
        data={'customer_id': k8s_platform.customer},
    )
    assert resp.status_int == 404
    assert 'event-driven' in resp.json['message']


def _graph(sre_client, token, platform, job_id=None, **params):
    return sre_client.request(
        _url(platform, job_id, report_type='graph'),
        auth=token,
        data={'customer_id': platform.customer, **params},
    )


@pytest.mark.parametrize('job_route', (False, True), ids=('latest', 'job'))
def test_rbac_graph_svg(
    sre_client,
    system_user_token,
    k8s_platform,
    rbac_job,
    rbac_latest_pair,
    job_route,
    monkeypatch,
):
    monkeypatch.setattr(
        'handlers.reports.rbac_report_handler.render_svg',
        lambda _: b'<svg/>',
    )
    resp = _graph(
        sre_client,
        system_user_token,
        k8s_platform,
        rbac_job.id if job_route else None,
        kind='ServiceAccount',
        name='app',
        namespace='team',
    )
    assert resp.status_int == 200, resp.json
    content = resp.json['data']
    assert content['job_id'] == rbac_job.id
    assert content['format'] == 'svg'
    assert content['obfuscated'] is False
    assert content['platform_id'] == k8s_platform.id
    assert content['tenant_name'] == k8s_platform.tenant_name
    assert content['customer_name'] == k8s_platform.customer
    assert 'root' not in content
    report_id = f'job-{rbac_job.id}' if job_route else 'latest'
    assert f'rbac-graph-platform-{k8s_platform.id}-{report_id}.svg' in unquote(
        content['url']
    )
    assert requests.get(content['url']).content == b'<svg/>'
    assert content['items'] == [
        {
            'subject': 'ServiceAccount:team/app',
            'binding': 'ClusterRoleBinding:crb',
            'role': 'ClusterRole:super',
            'scope': 'cluster-wide',
            'aggregated_via': None,
            'workloads': ['Pod/app-pod'],
        }
    ]


def test_rbac_graph_dot(
    sre_client, system_user_token, k8s_platform, rbac_latest_pair
):
    resp = _graph(
        sre_client,
        system_user_token,
        k8s_platform,
        kind='ClusterRole',
        name='super',
        format='dot',
    )
    assert resp.status_int == 200, resp.json
    url = resp.json['data']['url']
    assert '.dot' in unquote(url)
    graph = requests.get(url).text
    assert graph.startswith('digraph rbac {')
    assert '"ClusterRoleBinding:crb" -> "ClusterRole:super"' in graph


@pytest.mark.parametrize(
    'params,status',
    (
        ({'kind': 'ClusterRole', 'name': 'missing'}, 404),
        ({'kind': 'ServiceAccount', 'name': 'app'}, 400),
        ({'kind': 'ClusterRole', 'name': 'super', 'namespace': 'x'}, 400),
        ({'kind': 'CronJob', 'name': 'x', 'namespace': 'team'}, 400),
    ),
    ids=('not-found', 'namespace-required', 'namespace-denied', 'bad-kind'),
)
def test_rbac_graph_errors(
    sre_client,
    system_user_token,
    k8s_platform,
    rbac_latest_pair,
    params,
    status,
):
    resp = _graph(sre_client, system_user_token, k8s_platform, **params)
    assert resp.status_int == status, resp.json


def test_rbac_graph_not_found_message_has_namespace(
    sre_client, system_user_token, k8s_platform, rbac_latest_pair
):
    resp = _graph(
        sre_client,
        system_user_token,
        k8s_platform,
        kind='ServiceAccount',
        name='app',
        namespace='default',
    )
    assert resp.status_int == 404, resp.json
    assert 'ServiceAccount default/app not found' in resp.json['message']


def _workloads_graph(sre_client, token, platform, job_id=None, **params):
    if job_id:
        url = f'/reports/workloads/graph/jobs/{job_id}'
    else:
        url = f'/reports/workloads/platforms/k8s/{platform.id}/graph/latest'
    return sre_client.request(
        url,
        auth=token,
        data={'customer_id': platform.customer, **params},
    )


@pytest.mark.parametrize('job_route', (False, True), ids=('latest', 'job'))
def test_workloads_graph_svg(
    sre_client,
    system_user_token,
    k8s_platform,
    rbac_job,
    rbac_latest_pair,
    job_route,
    monkeypatch,
):
    monkeypatch.setattr(
        'handlers.reports.rbac_report_handler.render_svg',
        lambda _: b'<svg/>',
    )
    resp = _workloads_graph(
        sre_client,
        system_user_token,
        k8s_platform,
        rbac_job.id if job_route else None,
        kind='ServiceAccount',
        name='app',
        namespace='team',
    )
    assert resp.status_int == 200, resp.json
    content = resp.json['data']
    assert content['job_id'] == rbac_job.id
    assert content['format'] == 'svg'
    assert content['platform_id'] == k8s_platform.id
    report_id = f'job-{rbac_job.id}' if job_route else 'latest'
    assert (
        f'workloads-graph-platform-{k8s_platform.id}-{report_id}.svg'
        in unquote(content['url'])
    )
    assert requests.get(content['url']).content == b'<svg/>'
    assert content['items'] == [
        {
            'namespace': 'team',
            'pod': 'app-pod',
            'service_account': 'app',
            'workload': None,
            'owners': [],
        }
    ]
    assert 'warnings' not in content


def test_workloads_graph_dot(
    sre_client, system_user_token, k8s_platform, rbac_latest_pair
):
    resp = _workloads_graph(
        sre_client,
        system_user_token,
        k8s_platform,
        kind='Pod',
        name='app-pod',
        namespace='team',
        format='dot',
    )
    assert resp.status_int == 200, resp.json
    graph = requests.get(resp.json['data']['url']).text
    assert graph.startswith('digraph workloads {')
    assert '"Pod:team/app-pod" -> "ServiceAccount:team/app"' in graph


@pytest.mark.parametrize(
    'params,status',
    (
        ({'kind': 'Pod', 'name': 'app-pod', 'namespace': 'default'}, 404),
        (
            {
                'kind': 'ServiceAccount',
                'name': 'app',
                'namespace': 'default',
            },
            404,
        ),
        ({'kind': 'Pod', 'name': 'app-pod'}, 400),
        ({'kind': 'ClusterRole', 'name': 'x', 'namespace': 'team'}, 400),
    ),
    ids=(
        'pod-not-found',
        'service-account-not-used',
        'namespace-required',
        'bad-kind',
    ),
)
def test_workloads_graph_errors(
    sre_client,
    system_user_token,
    k8s_platform,
    rbac_latest_pair,
    params,
    status,
):
    resp = _workloads_graph(
        sre_client, system_user_token, k8s_platform, **params
    )
    assert resp.status_int == status, resp.json
    if status == 404:
        if params['kind'] == 'ServiceAccount':
            assert (
                'No Pods in the RBAC inventory snapshot'
                in resp.json['message']
            )
            assert (
                'were found using ServiceAccount default/app'
                in resp.json['message']
            )
        else:
            assert 'Pod default/app-pod not found' in resp.json['message']
