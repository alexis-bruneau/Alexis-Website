/************** HOW FAR THE MAP CAN BE MOVED (sold map and active map) **************
 * The limit follows the listings: the box around the outermost ones, plus a margin on the screen, plus whatever floats over
 * the map on that side, so a listing at the edge can be brought out from under the insights drawer or a side panel.
 * The margin is in pixels, so "a bit past the last listing" looks the same at every zoom.
 */
(function () {
  const MARGIN_PX = 100;   // how far past the outermost listing the map can go (a marker label is 80px wide)
  const CITY = [[44.96, -76.36], [45.54, -75.25]];   // City of Ottawa: the limit until the listings arrive
  const SANE = [[44.7, -76.8], [45.8, -74.9]];       // a listing placed outside this is a bad coordinate: ignored beyond it

  /** Sets the limit on a Leaflet map. Returns show(latlngs): call it with the listings' [lat, lng] pairs (or two corners). */
  window.limitMapToListings = function (map) {
    let extent = L.latLngBounds(CITY);

    function limit() {
      // visibleMapPadding (neighbourhoods.js, loaded after the page script) = the margin + what covers the map on each side
      const pad = typeof visibleMapPadding === "function" ? visibleMapPadding(MARGIN_PX) : { padding: [MARGIN_PX, MARGIN_PX] };
      const zoom = map.getZoom();
      const northWest = map.project(extent.getNorthWest(), zoom).subtract(L.point(pad.paddingTopLeft || pad.padding));
      const southEast = map.project(extent.getSouthEast(), zoom).add(L.point(pad.paddingBottomRight || pad.padding));
      return L.latLngBounds(map.unproject(northWest, zoom), map.unproject(southEast, zoom));
    }

    const apply = () => map.setMaxBounds(limit());
    map.on("zoomend resize", apply);   // the pixel margin covers a different distance now
    // Panels open and close without the map resizing: measure again as a drag starts, without moving the map under it
    map.on("dragstart", () => { map.options.maxBounds = limit(); });
    map.on("drag", () => map.panInsideBounds(map.options.maxBounds, { animate: false }));
    apply();

    return function show(latlngs) {
      if (!latlngs || !latlngs.length) return;
      const all = L.latLngBounds(latlngs);
      const clamp = (value, axis) => Math.min(Math.max(value, SANE[0][axis]), SANE[1][axis]);
      extent = L.latLngBounds([clamp(all.getSouth(), 0), clamp(all.getWest(), 1)], [clamp(all.getNorth(), 0), clamp(all.getEast(), 1)]);
      apply();
    };
  };
})();
