#!/usr/bin/env python3
"""Copy the listing photos from redfin-data to redfin-images, so redfin-data can be made private (D31).

Azure copies each photo itself (nothing is downloaded here). Nothing is deleted or changed in redfin-data. Photos
already in redfin-images at the same size are skipped, so it is safe to run again: run it once before the code that
reads redfin-images is deployed, and once after, for the photos added in between.
DRY RUN by default: nothing is written until you pass --apply.

Run from the repo root (needs AZURE_STORAGE_CONNECTION_STRING in .env):
    python redfin/scripts/copy_images.py           # dry run: how many photos would be copied
    python redfin/scripts/copy_images.py --apply   # copy them, then check that every photo is there

Exit code 1: after --apply, at least one photo is still missing from redfin-images.
"""
import argparse
import sys
import time
from concurrent.futures import ThreadPoolExecutor

from redfin import config
from redfin.storage import azure_store as store

PREFIX = "images/"


def sizes(container):
    """{blob name: size in bytes} of the photos in `container`."""
    return {b.name: b.size for b in container.list_blobs(name_starts_with=PREFIX)}


def missing(source, destination):
    """The names to copy: photos of `source` that `destination` lacks or holds at another size (an unfinished copy)."""
    return sorted(name for name, size in source.items() if destination.get(name) != size)


def copy_one(name, source, destination):
    """Copies one photo inside the storage account. Returns None when it worked, else what went wrong."""
    try:
        target = destination.get_blob_client(name)
        status = target.start_copy_from_url(source.get_blob_client(name).url)["copy_status"]
        while status == "pending":
            time.sleep(1)
            status = target.get_blob_properties().copy.status
        return None if status == "success" else f"{name}: copy {status}"
    except Exception as e:  # one failed photo must not stop the others
        return f"{name}: {type(e).__name__}: {e}"


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--apply", action="store_true", help="actually copy (default is a dry run)")
    args = ap.parse_args(argv)

    source, destination = store.container(), store.images_container()
    have = sizes(source)
    todo = missing(have, sizes(destination))
    print(f"{config.CONTAINER_NAME}: {len(have)} photos. To copy into {config.IMAGES_CONTAINER_NAME}: {len(todo)} "
          f"({sum(have[n] for n in todo) / 1e6:.0f} MB).")
    if not args.apply:
        print("DRY RUN: nothing written. Re-run with --apply to copy them.")
        return 0

    errors = []
    with ThreadPoolExecutor(max_workers=store.IMAGE_WORKERS) as pool:
        for i, error in enumerate(pool.map(lambda n: copy_one(n, source, destination), todo), 1):
            if error:
                errors.append(error)
            if i % 500 == 0:
                print(f"   {i}/{len(todo)}")
    for error in errors[:10]:
        print(f"   failed: {error}")

    left = missing(have, sizes(destination))
    if left:
        print(f"NOT DONE: {len(left)} photos are missing from {config.IMAGES_CONTAINER_NAME}. Run it again.")
        return 1
    print(f"Done: all {len(have)} photos are in {config.IMAGES_CONTAINER_NAME}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
