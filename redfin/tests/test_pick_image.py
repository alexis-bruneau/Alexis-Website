"""pick_image: the photo URL must use the data-source folder the page itself shows (photo/247 or photo/248)."""
from redfin.transform import parsing

CDN = "https://ssl.cdn-redfin.com"


def page(*urls):
    return "<html>" + "".join(f'<meta name="twitter:image" content="{u}">' for u in urls) + "</html>"


def test_source_247_listing_uses_its_own_folder():
    # 66 Bell St N: own photos in photo/247, the "similar homes" photos on the same page in photo/248
    html = page(
        f"{CDN}/photo/247/mbpaddedwide/066/genMid.X14238066_0.jpg",
        f"{CDN}/photo/248/mbphoto/164/genMid.X14237164_0.jpg",
    )
    url, kind = parsing.pick_image("X14238066", html)
    assert kind == "listing"
    assert url == f"{CDN}/photo/247/mbphotov3/066/genMid.X14238066_0.jpg"


def test_source_248_listing_unchanged():
    html = page(f"{CDN}/photo/248/mbphoto/123/genMid.X1234123_0.jpg")
    url, _ = parsing.pick_image("X1234123", html)
    assert url == f"{CDN}/photo/248/mbphotov3/123/genMid.X1234123_0.jpg"


def test_relisted_property_takes_folder_of_the_photo_it_picks():
    # photos of the earlier listing (other MLS) only: the folder and the MLS in the path come from that photo
    html = page(f"{CDN}/photo/247/mbphotov3/999/genMid.X5555999_3_0.jpg")
    url, _ = parsing.pick_image("X7777000", html)
    assert url == f"{CDN}/photo/247/mbphotov3/999/genMid.X5555999_3_0.jpg"


def test_prefers_photo_of_this_mls():
    html = page(
        f"{CDN}/photo/248/mbphoto/111/genMid.X1111111_0.jpg",
        f"{CDN}/photo/247/mbphoto/222/genMid.X2222222_0.jpg",
    )
    url, _ = parsing.pick_image("X2222222", html)
    assert url == f"{CDN}/photo/247/mbphotov3/222/genMid.X2222222_0.jpg"


def test_falls_back_to_default_folder_when_the_page_shows_no_url_for_it():
    html = "<html>genMid.X1234123_0.jpg</html>"   # the name appears, but not inside a full image URL
    url, _ = parsing.pick_image("X1234123", html)
    assert url == f"{CDN}/photo/248/mbphotov3/123/genMid.X1234123_0.jpg"


def test_no_photo_and_no_streetview():
    assert parsing.pick_image("X1", "<html></html>") == (None, None)
