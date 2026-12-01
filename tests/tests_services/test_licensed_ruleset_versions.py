import pytest

NAME = 'SHARED_RS'
LIC_A = 'license-a'
LIC_B = 'license-b'


def _dto(*versions: str) -> dict:
    return {
        'name': NAME,
        'cloud': 'AWS',
        'description': 'Shared',
        'version': versions[0],
        'versions': list(versions),
        'rules': ['rule-1'],
    }


@pytest.fixture
def sp():
    from services import SP

    yield SP
    if item := SP.ruleset_service.get_licensed(NAME):
        item.delete()


def _sync(sp, license_key: str, *versions: str) -> None:
    from lambdas.license_updater.handler import LicenseSync

    LicenseSync(sp)._update_rulesets(license_key, set(), [_dto(*versions)])


def _versions(sp) -> list[str]:
    return sp.ruleset_service.get_licensed(NAME).versions


def test_version_removed_by_one_license_kept_for_another(sp):
    _sync(sp, LIC_A, '2.0.0', '1.0.0')
    _sync(sp, LIC_B, '1.0.0')
    _sync(sp, LIC_A, '2.0.0')
    assert _versions(sp) == ['2.0.0', '1.0.0']

    _sync(sp, LIC_B, '2.0.0')
    item = sp.ruleset_service.get_licensed(NAME)
    assert item.versions == ['2.0.0']
    assert item.license_keys == [LIC_A, LIC_B]


def test_removed_latest_version_is_not_selected(sp):
    _sync(sp, LIC_A, '2.0.0', '1.0.0')
    _sync(sp, LIC_A, '1.0.0')
    assert sp.ruleset_service.get_licensed(NAME).latest_version == '1.0.0'


def test_legacy_record_is_seeded_from_aggregate_versions(sp):
    sp.ruleset_service.create(
        customer='SYSTEM',
        name=NAME,
        version='',
        cloud='AWS',
        rules=[],
        licensed=True,
        license_keys=[LIC_A, LIC_B],
        versions=['2.0.0', '1.0.0'],
    ).save()

    _sync(sp, LIC_A, '2.0.0')
    assert _versions(sp) == ['2.0.0', '1.0.0']  # B has not synced yet
    _sync(sp, LIC_B, '2.0.0')
    assert _versions(sp) == ['2.0.0']


def test_removing_license_recomputes_versions(sp):
    from services.license_service import LicenseService

    _sync(sp, LIC_A, '2.0.0')
    _sync(sp, LIC_B, '1.0.0')

    LicenseService.remove_ruleset_for_license(NAME, LIC_B)
    item = sp.ruleset_service.get_licensed(NAME)
    assert item.license_keys == [LIC_A]
    assert item.versions == ['2.0.0']

    LicenseService.remove_ruleset_for_license(NAME, LIC_A)
    assert sp.ruleset_service.get_licensed(NAME) is None


def test_license_versions_are_not_exposed_in_dto(sp):
    _sync(sp, LIC_A, '1.0.0')
    dto = sp.ruleset_service.dto(sp.ruleset_service.get_licensed(NAME))
    assert 'license_versions' not in dto
    assert dto['versions'] == ['1.0.0']
