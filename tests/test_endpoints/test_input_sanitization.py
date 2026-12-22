from helpers.constants import Env

SIGNUP = {
    'username': 'example',
    'password': 'Qwerty12345=',
    'customer_name': 'example',
    'customer_display_name': 'example\x00customer',
    'customer_admins': ['example@gmail.com'],
}


def test_control_chars_rejected_in_enforce_mode(sre_client, monkeypatch):
    monkeypatch.setenv(Env.INPUT_VALIDATION_MODE.value, 'enforce')
    resp = sre_client.request('/signup', 'POST', data=SIGNUP)
    assert resp.status_code == 400
    assert resp.json == {
        'errors': [
            {
                'location': ['customer_display_name'],
                'description': 'Value contains control characters',
            }
        ]
    }


def test_control_chars_reported_in_report_mode(sre_client, monkeypatch):
    monkeypatch.setenv(Env.INPUT_VALIDATION_MODE.value, 'report')
    resp = sre_client.request('/signup', 'POST', data=SIGNUP)
    assert resp.status_code == 201


def test_operator_keys_rejected_in_enforce_mode(sre_client, monkeypatch):
    monkeypatch.setenv(Env.INPUT_VALIDATION_MODE.value, 'enforce')
    resp = sre_client.request(
        '/signup',
        'POST',
        data={**SIGNUP, 'customer_display_name': 'x'} | {'$where': '1'},
    )
    assert resp.status_code == 400
    assert resp.json['errors'][0]['location'] == ['$where']
