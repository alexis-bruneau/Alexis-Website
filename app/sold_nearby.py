""""Sold nearby" in the listing chat: an experiment behind SOLD_NEARBY_ENABLED, off by default (D38).

Off: no route, no script, no stylesheet, and the chat answers as before. On (and the chat itself switched on):
    POST /ask/sold   {"sold_focus": {"picked", "answer"}, "state": {...}, "lang"} -> {"focus", "offer", "block"}
                     the offer line for what the chat is about, with the rows a tap shows. No model call. Needs the
                     chat's cookie, checked before anything loads.
    the two map pages get the add-on's script (and stylesheet) added to their HTML.
The rules and every sentence are in redfin.search.nearby; the picking in redfin.search.similar.
"""
import os
import sys

from flask import jsonify, request

from redfin.search import nearby

try:
    from . import ratelimit
except ImportError:
    import ratelimit

PER_MINUTE = 120      # offers asked per visitor: one per home clicked, so far above ordinary use

ACTIVE_STYLE = '<link rel="stylesheet" href="/static/css/sold_nearby.css" />'
ACTIVE_SCRIPT = '<script src="/static/js/sold_nearby.js"></script>'    # after chat.js, whose hooks it uses
SOLD_SCRIPT = '<script src="/static/js/sold_link.js"></script>'        # opens the sold map as a chat link asks


def enabled_from_env():
    return os.getenv("SOLD_NEARBY_ENABLED", "").strip().lower() in ("1", "true", "yes", "on")


def _insert(html, before, tag):
    at = html.rfind(before)
    return html if at < 0 else f"{html[:at]}  {tag}\n{html[at:]}"


def add_to_page(html, service, page):
    """The page's HTML, unchanged unless the experiment and the chat are both on."""
    if not (service.sold_nearby and service.enabled):
        return html
    if page == "sold":
        return _insert(html, "</body>", SOLD_SCRIPT)
    return _insert(_insert(html, "</head>", ACTIVE_STYLE), "</body>", ACTIVE_SCRIPT)


def register(bp, service):
    """Adds /ask/sold to the chat's blueprint."""
    limiter = ratelimit.RateLimiter(PER_MINUTE, window=60)

    @bp.route("/ask/sold", methods=["POST"])
    def sold():
        if not service.enabled:
            return jsonify({"error": "The chat is switched off."}), 503
        if not service.authed():                       # first: nothing loads without the cookie
            return jsonify({"error": "Log in to use the chat."}), 401
        if not request.is_json:
            return jsonify({"error": "Send JSON."}), 415
        wait = limiter.hit(ratelimit.client_key(request.remote_addr))
        if wait:
            response = jsonify({"error": "Too many requests. Wait a minute, then try again."})
            response.status_code = 429
            response.headers["Retry-After"] = str(int(wait))
            return response
        body = request.get_json(silent=True)
        body = body if isinstance(body, dict) else {}
        state = body.get("state") if isinstance(body.get("state"), dict) else {}
        try:
            focused = nearby.focus(body.get("sold_focus"))
            if focused["kind"] in ("none", "several", "which"):        # nothing to offer: don't load the tables
                return jsonify({"focus": focused, "offer": None, "block": None})
            return jsonify(nearby.offer_for(service.loader.get(), focused, state, body.get("lang")))
        except Exception as exc:  # an offer is optional: the chat and the map keep working
            sys.stderr.write(f"ERROR in /ask/sold: {type(exc).__name__}\n")
            return jsonify({"error": "No sales to offer right now."}), 500
