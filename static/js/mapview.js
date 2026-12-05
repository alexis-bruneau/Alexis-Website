/************** KEEP THE AREA WHEN SWITCHING BETWEEN THE SOLD AND ACTIVE MAPS (D61) **************
 * A click on a link to the other map leaves a note in sessionStorage: the map's centre and zoom, the area mode, the
 * circle and the picked neighbourhood. The other map reads it once, removes it and starts there, so a reload, a bookmark
 * or a typed address gets the usual defaults. Filters are not carried: sold and active have different ones. The URLs
 * stay clean, and with storage off both maps simply start at their defaults.
 * Loaded before map.js / active.js, which start from window.mapView.carried; neighbourhoods.js restores that mode.
 */
(function () {
  const KEY = "qi-map-view-v1";
  const MAPS = ["/ottawa_map", "/ottawa_active"];
  const MAX_AGE_MS = 2 * 60 * 1000;   // a note left by a click that never arrived does not apply to a later visit

  const isPoint = (p) => Array.isArray(p) && p.length === 2 && p.every(Number.isFinite)
    && Math.abs(p[0]) <= 90 && Math.abs(p[1]) <= 180;
  const between = (v, lo, hi) => Number.isFinite(v) && v >= lo && v <= hi;
  const isNeighbourhood = (n) => n === null || (!!n && Number.isInteger(n.id) && n.id >= 0 && typeof n.name === "string");

  function valid(v) {
    return !!v && v.to === location.pathname && between(Date.now() - v.at, 0, MAX_AGE_MS)
      && isPoint(v.center) && between(v.zoom, 10, 19)                  // the maps' zoom limits
      && isPoint(v.circle) && between(v.radiusKm, 0, 60)              // the radius box's limits
      && (v.mode === "circle" || v.mode === "neighbourhood") && isNeighbourhood(v.neighbourhood);
  }

  function take() {
    try {
      const raw = sessionStorage.getItem(KEY);
      if (raw === null) return null;
      sessionStorage.removeItem(KEY);
      const value = JSON.parse(raw);
      return valid(value) ? value : null;
    } catch (e) { return null; }
  }
  const carried = take();

  // The page's own globals (map, circle, handle, areaMode, selectedNeighbourhood), read at the moment of the click
  function leave(to) {
    try {
      const center = map.getCenter(), spot = handle.getLatLng(), inNb = areaMode === "neighbourhood";
      sessionStorage.setItem(KEY, JSON.stringify({
        to, at: Date.now(),
        center: [center.lat, center.lng], zoom: map.getZoom(),
        // a drawn area exists on the active map only (D59): from "draw" the other map gets the view and the circle
        mode: inNb ? "neighbourhood" : "circle",
        circle: [spot.lat, spot.lng], radiusKm: Number((circle.getRadius() / 1000).toFixed(3)),
        neighbourhood: inNb && selectedNeighbourhood ? { id: selectedNeighbourhood.id, name: selectedNeighbourhood.name } : null,
      }));
    } catch (e) { /* storage off, or the map did not start */ }
  }

  document.addEventListener("click", (e) => {
    // a plain click only: a new tab or window is a fresh visit
    if (e.defaultPrevented || e.button !== 0 || e.metaKey || e.ctrlKey || e.shiftKey || e.altKey) return;
    const link = e.target.closest && e.target.closest("a[href]");
    if (!link || link.target === "_blank") return;
    const url = new URL(link.href, location.href);
    if (url.origin !== location.origin || url.pathname === location.pathname || !MAPS.includes(url.pathname)) return;
    leave(url.pathname);
  });

  window.mapView = {
    carried,
    /** Runs the page's first data request. A carried neighbourhood is set up by neighbourhoods.js, which loads after the
     *  page's script, so then the request waits until every script has run. */
    firstFetch(fetchData) {
      if (carried && carried.mode === "neighbourhood" && document.readyState === "loading") {
        document.addEventListener("DOMContentLoaded", () => fetchData(), { once: true });
      } else {
        fetchData();
      }
    },
  };
})();
