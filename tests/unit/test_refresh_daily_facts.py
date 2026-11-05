import pytest

from superset.refresh_daily_facts import HOSTS_PATH, excluded_host_filter


def test_configured_test_sites_are_excluded_and_unknown_hosts_kept():
    assert excluded_host_filter(HOSTS_PATH) == (
        "COALESCE(landing_page_host, '(not set)') NOT IN "
        "('localhost', 'staging.example.com')"
    )


@pytest.mark.parametrize("hosts", ["[]", "[\"x'); DROP TABLE t; --\"]", "[Localhost]"])
def test_unsafe_or_empty_host_lists_are_rejected(tmp_path, hosts):
    path = tmp_path / "download_events.yaml"
    path.write_text(f"report_excluded_hosts: {hosts}\n")
    with pytest.raises(ValueError, match="report_excluded_hosts"):
        excluded_host_filter(path)
