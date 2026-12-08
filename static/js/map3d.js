/************** 3D VIEW OF THE SOLD MAP, only at /ottawa_map?map=3d (D64, a spike) **************
 * MapLibre GL JS with OpenFreeMap vector tiles and extruded buildings, plus an "Open in Street View" link on each listing.
 *
 * map.js runs unchanged: it still fetches, filters and handles pin clicks on its Leaflet map. This script hides that map
 * and draws the same pins and search circle with MapLibre on top of it, so the filters, insights and listings need no
 * second copy. Adopting MapLibre for real means removing Leaflet underneath; this is only for judging the look and speed.
 * If MapLibre, WebGL or the tile style fails, the Leaflet map stays on screen.
 *
 * Loaded after map.js, whose globals it uses: map, circle, handle, radiusInput, markersCluster, locationMarkersMap,
 * currentPoints, selectedLocationKey, updateMapMarkers, clearLocationSelection, fetchFilteredPoints, cssVar.
 * The chat, neighbourhood mode and their map drawings are Leaflet-only, so this page does not offer them.
 */
(function () {
  // The Street View link works whichever map ends up on screen
  addStreetViewLinks("listingRows");
  addStreetViewLinks("mobileListingRows");

  // A neighbourhood carried over from the active map cannot be drawn here (neighbourhoods.js loads after this script)
  if (window.mapView.carried) window.mapView.carried.mode = "circle";

  if (!window.maplibregl) return;

  const STYLE = "https://tiles.openfreemap.org/styles/liberty";
  const TILT = 50;
  const ZOOM_OFFSET = 1;   // MapLibre's tiles are 512px, Leaflet's 256px: the same view is one zoom level lower

  const box = document.createElement("div");
  box.id = "map3d";
  map.getContainer().appendChild(box);
  // Leaflet ignores what happens on the 3D map, which sits inside its box
  L.DomEvent.disableClickPropagation(box);
  L.DomEvent.disableScrollPropagation(box);

  let gl;
  try {
    const start = map.getCenter();
    gl = new maplibregl.Map({
      container: box,
      style: STYLE,
      center: [start.lng, start.lat],
      zoom: map.getZoom() - ZOOM_OFFSET,
      minZoom: 10 - ZOOM_OFFSET,
      maxZoom: 18,
      pitch: TILT,
      maxPitch: 60,
      attributionControl: { compact: true },
    });
  } catch (err) {   // no WebGL
    console.error("The 3D map did not start:", err);
    box.remove();
    return;
  }

  let ready = false;
  let points = [];
  const pins = new Map();   // pin id -> maplibregl.Marker

  // ───────── what map.js draws, drawn again here ─────────
  const drawPins = window.updateMapMarkers;
  window.updateMapMarkers = function (filtered) {
    drawPins(filtered);   // sets each Leaflet marker's label and click handler, which the pins here reuse
    points = filtered;
    if (ready) draw();
  };
  const clearSelection = window.clearLocationSelection;
  window.clearLocationSelection = function () {
    clearSelection();
    markSelected();
  };

  const keyOf = (pt) => `${Number(pt.latitude).toFixed(7)},${Number(pt.longitude).toFixed(7)}`;   // as in map.js

  function salesData() {
    const features = new Map();
    points.forEach((pt) => {
      if (pt.latitude == null || pt.longitude == null) return;
      const key = keyOf(pt);
      if (features.has(key) || !locationMarkersMap.has(key)) return;
      const lng = Number(pt.longitude), lat = Number(pt.latitude);
      features.set(key, { type: "Feature", geometry: { type: "Point", coordinates: [lng, lat] }, properties: { key, lng, lat } });
    });
    return { type: "FeatureCollection", features: [...features.values()] };
  }

  /** The search circle as a polygon: MapLibre has no circle measured in metres. */
  function circleData(lat, lng) {
    const radius = circle.getRadius();
    const perDegree = 111320;
    const ring = [];
    for (let i = 0; i <= 96; i++) {
      const a = (i / 96) * 2 * Math.PI;
      ring.push([lng + (radius * Math.sin(a)) / (perDegree * Math.cos((lat * Math.PI) / 180)),
                 lat + (radius * Math.cos(a)) / perDegree]);
    }
    return { type: "Feature", geometry: { type: "Polygon", coordinates: [ring] }, properties: {} };
  }

  function drawCircle() {
    const at = handle.getLatLng();
    spot.setLngLat([at.lng, at.lat]);
    gl.getSource("area").setData(circleData(at.lat, at.lng));
  }

  function draw() {
    if (map.hasLayer(markersCluster)) map.removeLayer(markersCluster);   // no hidden pins to keep up to date
    pins.forEach((pin) => pin.remove());   // a place can have a new label after a filter change
    pins.clear();
    gl.getSource("sales").setData(salesData());
    drawCircle();
  }

  // ───────── the pins: the same HTML and classes as the Leaflet markers ─────────
  function pinElement(className, html, onPick) {
    const el = document.createElement("div");
    el.className = className;
    el.innerHTML = html;
    el.style.width = "80px";
    el.style.height = "24px";
    el.tabIndex = 0;
    el.setAttribute("role", "button");
    el.addEventListener("click", onPick);
    el.addEventListener("keydown", (e) => { if (e.key === "Enter") onPick(); });
    return el;
  }

  function newPin(props, lngLat) {
    if (props.cluster) {
      const count = props.point_count;
      return pinElement("cluster-marker",
        `<div class="cluster-label" title="${count} listings" aria-label="${count} listings">${count}</div>`,
        () => gl.getSource("sales").getClusterExpansionZoom(props.cluster_id)
          .then((zoom) => gl.easeTo({ center: lngLat, zoom })));
    }
    const marker = locationMarkersMap.get(props.key);
    const icon = marker.options.icon.options;
    const el = pinElement(icon.className, icon.html, () => {
      marker.fire("click");   // map.js's own handler: opens the listings at this home
      markSelected();
    });
    el.dataset.key = props.key;
    return el;
  }

  function markSelected() {
    pins.forEach((pin) => {
      const el = pin.getElement();
      el.classList.toggle("marker-selected", !!selectedLocationKey && el.dataset.key === selectedLocationKey);
    });
  }

  /** Keeps one HTML pin per cluster or place in view. */
  function syncPins() {
    if (!ready || !gl.isSourceLoaded("sales")) return;
    const wide = box.clientWidth, high = box.clientHeight, spare = 200;
    const wanted = new Map();
    gl.querySourceFeatures("sales").forEach((feature) => {
      const props = feature.properties;
      const lngLat = props.cluster ? feature.geometry.coordinates : [props.lng, props.lat];
      const id = props.cluster ? `cluster:${props.cluster_id}:${props.point_count}` : props.key;
      if (wanted.has(id)) return;   // the same feature comes back once per tile
      const at = gl.project(lngLat);
      if (at.x < -spare || at.x > wide + spare || at.y < -spare || at.y > high + spare) return;
      wanted.set(id, { props, lngLat });
    });
    pins.forEach((pin, id) => {
      if (!wanted.has(id)) { pin.remove(); pins.delete(id); }
    });
    wanted.forEach(({ props, lngLat }, id) => {
      if (!pins.has(id)) pins.set(id, new maplibregl.Marker({ element: newPin(props, lngLat) }).setLngLat(lngLat).addTo(gl));
    });
    markSelected();
  }

  // ───────── the circle's drag handle ─────────
  const grip = document.createElement("div");
  grip.className = "drag-handle";
  grip.style.width = grip.style.height = "24px";
  grip.title = "Drag to move search area";
  const spot = new maplibregl.Marker({ element: grip, draggable: true }).setLngLat(gl.getCenter());
  spot.on("drag", () => {
    const at = spot.getLngLat();
    gl.getSource("area").setData(circleData(at.lat, at.lng));
  });
  spot.on("dragend", () => {
    const at = spot.getLngLat();
    handle.setLatLng([at.lat, at.lng]);
    circle.setLatLng([at.lat, at.lng]);
    fetchFilteredPoints();
  });
  // map.js's own listener runs first and sets the radius
  radiusInput.addEventListener("change", () => { if (ready) drawCircle(); });

  // ───────── controls ─────────
  const tiltControl = {
    onAdd() {
      const group = document.createElement("div");
      group.className = "maplibregl-ctrl maplibregl-ctrl-group";
      const button = document.createElement("button");
      button.type = "button";
      button.className = "tilt-btn";
      const label = () => {
        const tilted = gl.getPitch() > 5;
        button.textContent = tilted ? "2D" : "3D";
        button.title = tilted ? "Look straight down" : "Tilt the map";
        button.setAttribute("aria-label", button.title);
      };
      button.addEventListener("click", () => gl.easeTo({ pitch: gl.getPitch() > 5 ? 0 : TILT }));
      gl.on("pitchend", label);
      label();
      group.appendChild(button);
      return group;
    },
    onRemove() {},
  };
  gl.addControl(new maplibregl.NavigationControl({ visualizePitch: true }), "bottom-right");
  gl.addControl(tiltControl, "bottom-right");

  // ───────── events ─────────
  gl.on("click", (e) => {
    // a click on the map itself does what it does on the Leaflet map: closes the filters and the listings
    if (!e.originalEvent.target.closest(".maplibregl-marker")) map.fire("click");
  });
  // The Leaflet map follows, so switching to the active map keeps the view (mapview.js)
  gl.on("moveend", () => {
    if (!ready) return;
    const c = gl.getCenter();
    map.setView([c.lat, c.lng], Math.round(gl.getZoom() + ZOOM_OFFSET), { animate: false });
    syncPins();
  });
  gl.on("sourcedata", (e) => { if (e.sourceId === "sales" && e.isSourceLoaded) syncPins(); });
  gl.on("idle", syncPins);
  gl.on("error", (e) => console.error("3D map:", e.error || e));

  gl.on("load", () => {
    const accent = cssVar("--accent", "#0f6b5c");
    gl.addSource("area", { type: "geojson", data: circleData(handle.getLatLng().lat, handle.getLatLng().lng) });
    gl.addLayer({ id: "area-fill", type: "fill", source: "area", paint: { "fill-color": accent, "fill-opacity": 0.06 } });
    gl.addLayer({ id: "area-line", type: "line", source: "area", paint: { "line-color": accent, "line-width": 1.5 } });
    // Same grouping as the Leaflet map: within 90px, and no clusters from its zoom 17 up
    gl.addSource("sales", { type: "geojson", data: { type: "FeatureCollection", features: [] },
      cluster: true, clusterRadius: 90, clusterMaxZoom: 17 - ZOOM_OFFSET - 1 });
    // MapLibre loads a source's tiles only if a layer uses it; the pins themselves are HTML
    gl.addLayer({ id: "sales-hidden", type: "circle", source: "sales", paint: { "circle-opacity": 0, "circle-radius": 1 } });
    spot.addTo(gl);
    ready = true;

    document.body.classList.add("map3d-on");
    map.eachLayer((layer) => { if (layer instanceof L.TileLayer) map.removeLayer(layer); });
    ["dragging", "touchZoom", "scrollWheelZoom", "doubleClickZoom", "boxZoom", "keyboard"]
      .forEach((name) => map[name] && map[name].disable());
    draw();
  });

  // ───────── Street View ─────────
  /** Adds the link to every listing row, now and each time map.js redraws the list. A Maps URL needs no key, and opens
   *  Google's own site: Google's terms do not allow its panoramas on a page with another company's map. */
  function addStreetViewLinks(listId) {
    const list = document.getElementById(listId);
    if (!list) return;
    new MutationObserver(() => {
      list.querySelectorAll(".listing-row:not([data-sv])").forEach((row) => {
        row.dataset.sv = "1";
        const mls = row.dataset.mls || row.id.replace(/^listing-/, "");
        const pt = currentPoints.find((p) => String(p.mls) === mls);
        const info = row.querySelector(".listing-info");
        if (!pt || !info || pt.latitude == null || pt.longitude == null) return;
        const link = document.createElement("a");
        link.className = "view-btn sv-btn";
        link.href = `https://www.google.com/maps/@?api=1&map_action=pano&viewpoint=${Number(pt.latitude)},${Number(pt.longitude)}`;
        link.target = "_blank";
        link.rel = "noopener noreferrer";
        link.textContent = "Open in Street View";
        link.addEventListener("click", (e) => e.stopPropagation());   // not also the row, which opens the listing
        info.appendChild(link);
      });
    }).observe(list, { childList: true });
  }
})();
