"""The 3D spike (D64) is opt-in: /ottawa_map is the Leaflet page unless the address asks for ?map=3d."""
import pytest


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


@pytest.mark.parametrize("path", ["/ottawa_map", "/ottawa_map?map=2d", "/ottawa_active?map=3d"])
def test_the_usual_pages_load_nothing_of_the_spike(client, path):
    html = client.get(path).get_data(as_text=True)
    assert "maplibre" not in html and "map3d" not in html
    assert "/static/js/chat.js" in html


def test_map_3d_loads_maplibre_after_the_page_script_and_leaves_the_chat_out(client):
    html = client.get("/ottawa_map?map=3d").get_data(as_text=True)
    assert "map3d-mode" in html
    assert html.index("/static/js/map.js") < html.index("maplibre-gl.js") < html.index("/static/js/map3d.js")
    assert "/static/js/chat.js" not in html
    assert '<link rel="canonical" href="https://quartierinsights.ca/ottawa_map" />' in html
