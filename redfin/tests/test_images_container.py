"""Photos live in their own public container, everything else in the private one (D31). No Azure: fake containers."""
import importlib.util
from pathlib import Path
from types import SimpleNamespace

import pytest

from redfin import config
from redfin.storage import azure_store as store

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "copy_images.py"
JPEG = b"\xff\xd8\xff" + b"photo"


def load_copy_script():
    spec = importlib.util.spec_from_file_location("copy_images", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class Container:
    """The few calls the code makes, over a dict of {blob name: bytes}."""

    def __init__(self, blobs=None, fail=()):
        self.blobs, self.fail = dict(blobs or {}), set(fail)

    def list_blobs(self, name_starts_with=""):
        return [SimpleNamespace(name=n, size=len(d)) for n, d in self.blobs.items() if n.startswith(name_starts_with)]

    def get_blob_client(self, name):
        def upload_blob(data, overwrite=False):
            self.blobs[name] = data

        def start_copy_from_url(url):
            if name in self.fail:
                return {"copy_status": "failed"}
            source, source_name = url
            self.blobs[name] = source.blobs[source_name]
            return {"copy_status": "success"}

        return SimpleNamespace(upload_blob=upload_blob, start_copy_from_url=start_copy_from_url, url=(self, name))


@pytest.fixture
def containers(monkeypatch):
    data, images = Container(), Container()
    monkeypatch.setattr(store, "_clients", {config.CONTAINER_NAME: data, config.IMAGES_CONTAINER_NAME: images})
    monkeypatch.setattr(store, "_existing_images", set())
    return data, images


def test_photo_addresses_point_at_the_images_container():
    assert config.IMAGES_CONTAINER_NAME != config.CONTAINER_NAME
    assert config.PUBLIC_BLOB_URL.endswith(f"/{config.IMAGES_CONTAINER_NAME}/")


def test_existing_photos_are_read_from_the_images_container(containers):
    data, images = containers
    data.blobs["images/OLD_1.jpg"] = JPEG
    images.blobs["images/NEW_1.jpg"] = JPEG
    assert store.load_existing_images() == {"images/NEW_1.jpg"}


def test_a_new_photo_is_uploaded_to_the_images_container_only(containers, monkeypatch):
    data, images = containers
    monkeypatch.setattr(store.requests, "get", lambda url, timeout: SimpleNamespace(status_code=200, content=JPEG))
    assert store.upload_image("X1", "https://example.com/photo.jpg") == "images/X1_1.jpg"
    assert images.blobs == {"images/X1_1.jpg": JPEG}
    assert data.blobs == {}


def test_copy_needs_missing_and_unfinished_photos_only():
    copy_images = load_copy_script()
    source = {"images/a.jpg": 10, "images/b.jpg": 20, "images/c.jpg": 30}
    destination = {"images/a.jpg": 10, "images/b.jpg": 0, "images/only-new.jpg": 5}
    assert copy_images.missing(source, destination) == ["images/b.jpg", "images/c.jpg"]


def test_dry_run_writes_nothing(containers, capsys):
    data, images = containers
    data.blobs["images/a.jpg"] = JPEG
    assert load_copy_script().main([]) == 0
    assert images.blobs == {}
    assert "DRY RUN" in capsys.readouterr().out


def test_apply_copies_photos_and_nothing_else(containers):
    data, images = containers
    data.blobs.update({"images/a.jpg": JPEG, "images/b.jpg": JPEG + b"b",
                       "silver/sale_history.parquet": b"private", "bronze/2026-11-01/a.html.gz": b"private"})
    before = dict(data.blobs)
    assert load_copy_script().main(["--apply"]) == 0
    assert images.blobs == {"images/a.jpg": JPEG, "images/b.jpg": JPEG + b"b"}
    assert data.blobs == before                       # the source is left as it was


def test_apply_says_when_a_photo_is_still_missing(containers):
    data, images = containers
    data.blobs.update({"images/a.jpg": JPEG, "images/b.jpg": JPEG})
    images.fail.add("images/b.jpg")
    assert load_copy_script().main(["--apply"]) == 1
