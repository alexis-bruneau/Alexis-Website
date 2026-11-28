"""What search engines read from the web app: robots.txt, the sitemap, the map pages' head and the permanent redirect."""
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).parent.parent
MAP_PAGES = ["/ottawa_map", "/ottawa_active"]


@pytest.fixture(scope="module")
def client():
    """app.main with no Azure (see test_analytics_wiring.main_app)."""
    mp = pytest.MonkeyPatch()
    mp.setenv("AZURE_STORAGE_CONNECTION_STRING", "")
    try:
        from app import main
    finally:
        mp.undo()
    return main.app.test_client()


def get(client, path, host="quartierinsights.ca"):
    response = client.get(path, base_url=f"http://{host}")
    response.get_data()   # reads and closes files sent from disk
    return response


def one(pattern, html):
    found = re.findall(pattern, html, flags=re.S)
    assert len(found) == 1, f"{pattern!r} found {len(found)} times"
    return found[0]


def test_robots_allows_everything_and_points_to_the_sitemap(client):
    response = get(client, "/robots.txt")
    assert response.status_code == 200 and response.mimetype == "text/plain"
    text = response.get_data(as_text=True)
    assert "Allow: /" in text and "Disallow" not in text
    assert "Sitemap: https://quartierinsights.ca/sitemap.xml" in text


def test_the_sitemap_lists_both_maps_and_nothing_else(client):
    response = get(client, "/sitemap.xml")
    assert response.status_code == 200 and response.mimetype == "application/xml"
    assert re.findall(r"<loc>(.*?)</loc>", response.get_data(as_text=True)) == [
        f"https://quartierinsights.ca{path}" for path in MAP_PAGES]


@pytest.mark.parametrize("path", MAP_PAGES)
def test_each_map_page_has_one_title_description_heading_and_its_own_address(client, path):
    html = get(client, path).get_data(as_text=True)
    assert "QuartierInsights" in one(r"<title>(.*?)</title>", html)
    assert 50 <= len(one(r'<meta name="description" content="([^"]*)"', html)) <= 160
    url = f"https://quartierinsights.ca{path}"
    assert one(r'<link rel="canonical" href="([^"]*)"', html) == url
    assert one(r'<meta property="og:url" content="([^"]*)"', html) == url
    assert one(r"<h1[^>]*>(.*?)</h1>", html).startswith("Ottawa")


@pytest.mark.parametrize("tag", [r"<title>(.*?)</title>", r'<meta name="description" content="([^"]*)"',
                                 r"<h1[^>]*>(.*?)</h1>"])
def test_the_two_maps_describe_themselves_differently(client, tag):
    sold, active = (one(tag, get(client, path).get_data(as_text=True)) for path in MAP_PAGES)
    assert sold != active


@pytest.mark.parametrize("path", MAP_PAGES)
def test_every_icon_and_preview_image_of_a_map_page_exists(client, path):
    html = get(client, path).get_data(as_text=True)
    files = re.findall(r'(?:href|content)="(?:https://quartierinsights\.ca)?(/static/images/[^"]+)"', html)
    assert len(files) == 4
    for name in files:
        assert (ROOT / name.lstrip("/")).is_file(), name


@pytest.mark.parametrize("host", ["quartierinsights.ca", "www.quartierinsights.ca"])
def test_the_front_door_moved_permanently_for_a_day_in_browsers(client, host):
    response = get(client, "/", host=host)
    assert response.status_code == 301
    assert response.headers["Location"] == "/ottawa_map"
    assert response.headers["Cache-Control"] == "public, max-age=86400"


def test_portfolio_pages_stay_out_of_search_results_on_the_map_domain_only(client):
    assert get(client, "/index.html").headers["X-Robots-Tag"] == "noindex"
    other = get(client, "/index.html", host="ca-alexis-web.azurecontainerapps.io")
    assert other.status_code == 200 and "X-Robots-Tag" not in other.headers


@pytest.mark.parametrize("path", MAP_PAGES + ["/robots.txt", "/sitemap.xml"])
def test_nothing_meant_for_search_engines_is_blocked(client, path):
    assert "X-Robots-Tag" not in get(client, path).headers
