# %%
# Imports #

import chrome_tab

# %%
# Tests #


def test_host_matches_itself_and_subdomains_only():
    assert chrome_tab.host_matches("voya.com", "voya.com")
    assert chrome_tab.host_matches("login.voya.com", "voya.com")
    assert chrome_tab.host_matches("My.Voya.com", "voya.com")
    assert not chrome_tab.host_matches("notvoya.com", "voya.com")
    assert not chrome_tab.host_matches("voya.com.example.net", "voya.com")
    assert not chrome_tab.host_matches("www.myaccountaccess.com", "citi.com")


def test_default_host_drops_www():
    assert chrome_tab.default_host("https://www.citi.com/") == "citi.com"
    assert chrome_tab.default_host("https://secure.chase.com/web/auth") == "secure.chase.com"


def test_guarded_script_wraps_code_behind_a_hostname_check():
    script = chrome_tab.guarded_script("var a = 1;\na + 1", "Example.com")
    assert script.startswith("if (!(location.hostname === \"example.com\"")
    assert "location.hostname.endsWith('.' + \"example.com\")" in script
    assert chrome_tab.WRONG_HOST_PREFIX in script
    assert script.endswith("else {\nvar a = 1;\na + 1\n}")


def test_guarded_script_quotes_the_host_as_a_js_string():
    script = chrome_tab.guarded_script("1", 'evil"); alert(1); ("')
    assert 'alert(1); (\\"' in script


def test_parse_tab_list_reads_ids_and_urls():
    raw = "11\t12\thttps://a.example.com/x?token=1\n\n21\t22\thttps://b.example.com/\nnoise\n"
    assert chrome_tab.parse_tab_list(raw) == [
        (11, 12, "https://a.example.com/x?token=1"),
        (21, 22, "https://b.example.com/"),
    ]


def test_tabs_on_host_filters_by_hostname_not_substring():
    tabs = [
        (1, 2, "https://online.citi.com/US/ag/dashboard"),
        (3, 4, "https://www.myaccountaccess.com/?next=citi.com"),
    ]
    assert chrome_tab.tabs_on_host(tabs, "citi.com") == [tabs[0]]


def test_grid_bounds_tiles_below_the_menu_bar():
    bounds = chrome_tab.grid_bounds(7, 4, (0, 0, 1920, 1080))
    assert len(bounds) == 7
    assert bounds[0] == (0, 25, 480, 552)
    assert bounds[3] == (1440, 25, 1920, 552)
    assert bounds[4] == (0, 552, 480, 1079)


def test_poll_keeps_waiting_through_empty_results():
    for value in ("", "missing value", "null", "false", "undefined", "  "):
        assert chrome_tab.is_empty_result(value)
    assert not chrome_tab.is_empty_result("0")
    assert not chrome_tab.is_empty_result('{"done":true}')


# %%
