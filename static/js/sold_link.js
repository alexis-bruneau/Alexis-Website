/* Opens the sold map on the area, period and filters a "Sold nearby" link in the listing chat asks for (D38):
   /ottawa_map#sn=1&lat=&lng=&r=&type=&beds=&min=&max=&from=&to=  (or nb=<neighbourhood id> instead of lat, lng, r).
   Added to the page only with SOLD_NEARBY_ENABLED. It sets the page's own controls just before its first request for
   sales, so the map, the list and the charts show the same set.
   Uses map.js globals: slider, priceSlider, dateOrigin, msPerDay, totalDays, circle, handle, radiusInput, map,
   selectedPTypes, selectedBeds, rangeMode, MIN_PRICE, MAX_PRICE, fetchFilteredPoints. */
(function soldLink() {
  const asked = new URLSearchParams(window.location.hash.slice(1));
  if (!asked.has("sn")) return;

  function apply() {
    const day = (iso) => Math.min(totalDays, Math.max(0, Math.round((new Date(iso) - dateOrigin) / msPerDay)));
    if (asked.get("from") && asked.get("to")) slider.noUiSlider.set([day(asked.get("from")), day(asked.get("to"))]);
    selectedPTypes = (asked.get("type") || "").split(",").filter(Boolean);
    document.querySelectorAll(".ptype-btn[data-ptype]").forEach((b) => b.classList.toggle("selected", selectedPTypes.includes(b.dataset.ptype)));
    selectedBeds = (asked.get("beds") || "").split(",").map(Number).filter(Boolean);
    rangeMode = false;
    document.querySelectorAll(".bed-btn").forEach((b) => b.classList.toggle("selected", selectedBeds.includes(Number(b.dataset.bed))));
    priceSlider.noUiSlider.set([Number(asked.get("min")) || MIN_PRICE, Number(asked.get("max")) || MAX_PRICE]);

    const neighbourhood = Number(asked.get("nb"));
    if (neighbourhood && typeof setAreaMode === "function") {
      setAreaMode("neighbourhood").then(() => selectNeighbourhood(neighbourhood, { zoom: true }));
      return true;      // the page asks for the sales itself once the neighbourhood is picked
    }
    const lat = Number(asked.get("lat")), lng = Number(asked.get("lng")), km = Number(asked.get("r"));
    if (Number.isFinite(lat) && Number.isFinite(lng) && lat && km > 0) {
      handle.setLatLng([lat, lng]);
      circle.setLatLng([lat, lng]);
      circle.setRadius(Math.min(km, 60) * 1000);
      radiusInput.value = Math.min(km, 60);
      // the whole circle, clear of the controls and the insights drawer
      map.fitBounds(circle.getBounds(), typeof visibleMapPadding === "function" ? visibleMapPadding(10) : undefined);
    }
    return false;
  }

  /** True when apply() asks for the sales by itself. A link that can't be applied leaves the page as it opens. */
  function tryApply() {
    try { return apply(); } catch (e) { console.error("Couldn't open the sales the link asked for:", e); return false; }
  }
  let applied = false;
  const original = window.fetchFilteredPoints;
  window.fetchFilteredPoints = function () {
    if (!applied) {
      applied = true;
      if (tryApply()) return undefined;
    }
    return original.apply(this, arguments);
  };
  // the page's own first load already ran (a slow script): apply now and ask again
  if (locationMarkersMap.size) {
    applied = true;
    if (!tryApply()) fetchFilteredPoints();
  }
})();
