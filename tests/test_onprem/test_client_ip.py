from onprem.api.client_ip import (
    parse_trusted_proxy_cidrs,
    resolve_client_ip,
)


def test_forwarded_ip_is_ignored_when_peer_is_not_trusted():
    assert (
        resolve_client_ip(
            '198.51.100.10',
            '203.0.113.8',
            parse_trusted_proxy_cidrs('10.0.0.0/24'),
        )
        == '198.51.100.10'
    )


def test_forwarded_ip_uses_first_untrusted_hop():
    assert (
        resolve_client_ip(
            '10.0.0.2',
            '203.0.113.8, 10.0.0.1',
            parse_trusted_proxy_cidrs('10.0.0.0/24'),
        )
        == '203.0.113.8'
    )


def test_invalid_forwarded_ip_falls_back_to_trusted_peer():
    assert (
        resolve_client_ip(
            '10.0.0.2',
            'not-an-ip',
            parse_trusted_proxy_cidrs('10.0.0.0/24'),
        )
        == '10.0.0.2'
    )


def test_invalid_trusted_proxy_cidrs_are_ignored():
    networks = parse_trusted_proxy_cidrs('10.0.0.0/24,invalid')

    assert len(networks) == 1
