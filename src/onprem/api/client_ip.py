import ipaddress

from helpers.log_helper import get_logger

_LOG = get_logger(__name__)


def parse_trusted_proxy_cidrs(
    trusted_proxy_cidrs: str,
) -> tuple[ipaddress.IPv4Network | ipaddress.IPv6Network, ...]:
    networks = []
    for cidr in trusted_proxy_cidrs.split(','):
        cidr = cidr.strip()
        if not cidr:
            continue
        try:
            networks.append(ipaddress.ip_network(cidr, strict=False))
        except ValueError:
            _LOG.warning('Ignoring invalid trusted proxy CIDR: %s', cidr)
    return tuple(networks)


def resolve_client_ip(
    remote_addr: str | None,
    forwarded_for: str | None,
    trusted_proxy_networks: tuple[
        ipaddress.IPv4Network | ipaddress.IPv6Network, ...
    ],
) -> str | None:
    if not remote_addr:
        return None

    try:
        peer = ipaddress.ip_address(remote_addr)
    except ValueError:
        return None

    if not any(peer in network for network in trusted_proxy_networks):
        return str(peer)
    if not forwarded_for:
        return str(peer)

    try:
        forwarded = [
            ipaddress.ip_address(item.strip())
            for item in forwarded_for.split(',')
        ]
    except ValueError:
        return str(peer)

    client = peer
    for candidate in reversed(forwarded):
        if not any(client in network for network in trusted_proxy_networks):
            break
        client = candidate
    return str(client)
