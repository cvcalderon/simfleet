// The map: Leaflet with the agents drawn as circles on a canvas, grouped with Supercluster,
// and the routes of the transports on screen.
/* global L, Supercluster */
import { api } from "./api.js";
import { agentColor, palette } from "./colors.js";

const TILE_URL = "https://tile.openstreetmap.org/{z}/{x}/{y}.png";
const TILE_ATTRIBUTION =
    '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors';
// Maximum number of routes drawn at once; with more transports on screen, the user zooms in.
export const MAX_ROUTES = 300;
// With more agents than this, drawing them without clusters shows a warning (the map may be slow).
export const UNGROUPED_WARNING = 1500;
// Agents whose routes are drawn (customers only when selected: they walk or ride a transport).
const ROUTE_CATEGORIES = new Set(["transport", "vehicle"]);
const RADIUS = { station: 7, stop: 6, transport: 6, vehicle: 6, customer: 4 };
// Between two polls the agents move smoothly from their previous position to the new one
// (one poll behind). With more agents drawn one by one than this, they jump instead.
const ANIMATE_LIMIT = 3000;
// Styles of the map: the OpenStreetMap tiles in grey (default) or in their own colours (see simfleet.css).
export const MAP_STYLES = ["grey", "normal"];
const MAP_STYLE_ICON =
    '<svg viewBox="0 0 16 16" width="16" height="16" aria-hidden="true"><circle cx="8" cy="8" r="6" ' +
    'fill="none" stroke="currentColor" stroke-width="1.6"/><path d="M8 2a6 6 0 0 1 0 12z" fill="currentColor"/></svg>';

function lerp(from, to, t) {
    return [from[0] + (to[0] - from[0]) * t, from[1] + (to[1] - from[1]) * t];
}

export class MapView {
    constructor(element, { center, zoom, onSelect, onRoutesNotice, mapStyle, onMapStyle }) {
        this.map = L.map(element, { preferCanvas: true, zoomControl: true, maxZoom: 19 })
            .setView(center, zoom);
        L.tileLayer(TILE_URL, { attribution: TILE_ATTRIBUTION, maxZoom: 19 }).addTo(this.map);
        this.addMapStyleButton(onMapStyle);
        this.setMapStyle(mapStyle);
        this.renderer = L.canvas({ padding: 0.3 });
        this.onSelect = onSelect;
        this.onRoutesNotice = onRoutesNotice;
        this.agents = [];
        this.byId = new Map();
        this.colorBy = "category";
        this.selectedId = null;
        this.showRoutes = true;
        this.clustering = true;
        this.points = new Map(); // agent id -> circle marker
        this.clusters = new Map(); // cluster id -> marker
        this.routes = new Map(); // agent id -> {signature, line}
        this.routesBusy = false;
        this.moves = new Map(); // agent id -> {from, to}: the movement of the current interval
        this.moveStart = 0;
        this.moveDuration = 500;
        this.lastUpdate = 0;
        this.highlight = L.circleMarker([0, 0], {
            renderer: this.renderer, radius: 11, color: "#212529", weight: 3, fill: false,
            interactive: false,
        });
        this.index = new Supercluster({
            radius: 48,
            maxZoom: 16,
            map: (p) => ({ counts: { [p.key]: 1 } }),
            reduce: (total, p) => {
                for (const key in p.counts) total.counts[key] = (total.counts[key] || 0) + p.counts[key];
            },
        });
        this.map.on("moveend", () => {
            this.drawAgents();
            this.updateRoutes();
        });
        requestAnimationFrame(() => this.animate());
    }

    // Called after every poll with the compact list of agents.
    update(agents) {
        const now = performance.now();
        // Each agent moves, during the next interval, from where it is drawn to its new position.
        const moves = new Map();
        for (const agent of agents) {
            if (!agent.position) continue;
            moves.set(agent.id, { from: this.position(agent.id) || agent.position, to: agent.position });
        }
        this.moves = moves;
        this.moveDuration = this.lastUpdate ? Math.min(2000, Math.max(100, now - this.lastUpdate)) : 1;
        this.moveStart = now;
        this.lastUpdate = now;
        this.agents = agents;
        this.byId = new Map(agents.map((a) => [a.id, a]));
        this.drawAgents();
    }

    // Where an agent is drawn now (between its previous and its new position).
    position(id) {
        const move = this.moves.get(id);
        if (!move) return null;
        const t = Math.min(1, (performance.now() - this.moveStart) / this.moveDuration);
        return lerp(move.from, move.to, t);
    }

    // Moves the agents drawn one by one, every frame, until they reach their new position.
    animate() {
        const moving = performance.now() - this.moveStart <= this.moveDuration + 50;
        if (moving && this.points.size <= ANIMATE_LIMIT) {
            for (const [id, marker] of this.points) {
                const position = this.position(id);
                if (position) marker.setLatLng(position);
            }
            if (this.selectedId && this.map.hasLayer(this.highlight)) {
                const position = this.position(this.selectedId);
                if (position) this.highlight.setLatLng(position);
            }
        }
        requestAnimationFrame(() => this.animate());
    }

    // Button below the zoom that switches the map between grey and its own colours.
    addMapStyleButton(onMapStyle) {
        const control = L.control({ position: "topleft" });
        control.onAdd = () => {
            const bar = L.DomUtil.create("div", "leaflet-bar sf-map-style");
            this.mapStyleButton = L.DomUtil.create("a", "", bar);
            this.mapStyleButton.href = "#";
            this.mapStyleButton.setAttribute("role", "button");
            this.mapStyleButton.innerHTML = MAP_STYLE_ICON;
            L.DomEvent.disableClickPropagation(bar);
            L.DomEvent.on(this.mapStyleButton, "click", (event) => {
                L.DomEvent.preventDefault(event);
                const style = this.mapStyle === "grey" ? "normal" : "grey";
                this.setMapStyle(style);
                onMapStyle(style);
            });
            return bar;
        };
        control.addTo(this.map);
    }

    // Colour filter of the map tiles: "grey" or "normal" (see simfleet.css).
    setMapStyle(style) {
        this.mapStyle = style;
        this.map.getContainer().dataset.mapStyle = style;
        const grey = style === "grey";
        this.mapStyleButton.classList.toggle("on", grey);
        this.mapStyleButton.title = grey ? "Grey map (click for the normal map)" : "Normal map (click for the grey map)";
        this.mapStyleButton.setAttribute("aria-pressed", String(grey));
        this.mapStyleButton.setAttribute("aria-label", "Grey map");
    }

    setColorBy(colorBy) {
        this.colorBy = colorBy;
        this.drawAgents();
        this.restyleRoutes();
    }

    setSelected(id) {
        this.selectedId = id;
        this.drawAgents();
        this.restyleRoutes();
        this.updateRoutes();
    }

    setClustering(on) {
        this.clustering = on;
        this.drawAgents();
    }

    setShowRoutes(show) {
        this.showRoutes = show;
        this.updateRoutes();
    }

    restyleRoutes() {
        for (const [id, route] of this.routes) {
            if (route.line) route.line.setStyle(this.routeStyle(id));
        }
    }

    centerOn(id) {
        const position = this.position(id);
        if (position) this.map.setView(position, Math.max(this.map.getZoom(), 17));
    }

    drawAgents() {
        const colorKey = this.colorBy === "phase" ? "phase" : "category";
        // The selected agent is never inside a cluster, so it can always be seen.
        const located = this.agents.filter((a) => a.position && a.id !== this.selectedId);
        const bounds = this.map.getBounds().pad(0.2);
        let features;
        if (this.clustering) {
            this.index.load(located.map((a) => ({
                type: "Feature",
                geometry: { type: "Point", coordinates: [a.position[1], a.position[0]] },
                properties: { agent: a, key: a[colorKey] },
            })));
            features = this.index.getClusters(
                [bounds.getWest(), bounds.getSouth(), bounds.getEast(), bounds.getNorth()],
                Math.round(this.map.getZoom()),
            );
        } else {
            // Every agent one by one, but only those on screen (and around it) are drawn.
            features = located
                .filter((a) => bounds.contains(a.position))
                .map((a) => ({
                    geometry: { coordinates: [a.position[1], a.position[0]] },
                    properties: { agent: a },
                }));
        }
        const seenPoints = new Set();
        const seenClusters = new Set();
        for (const feature of features) {
            const [lon, lat] = feature.geometry.coordinates;
            if (feature.properties.cluster) {
                seenClusters.add(feature.id);
                this.drawCluster(feature, lat, lon);
            } else {
                const agent = feature.properties.agent;
                seenPoints.add(agent.id);
                const [plat, plon] = this.position(agent.id) || [lat, lon];
                this.drawPoint(agent, plat, plon);
            }
        }
        const selected = this.selectedId && this.byId.get(this.selectedId);
        if (selected && selected.position) {
            const position = this.position(selected.id) || selected.position;
            seenPoints.add(selected.id);
            this.drawPoint(selected, position[0], position[1]);
            this.points.get(selected.id).bringToFront();
            this.highlight.setLatLng(position).addTo(this.map);
        } else {
            this.highlight.remove();
        }
        for (const [id, marker] of this.points) {
            if (!seenPoints.has(id)) { marker.remove(); this.points.delete(id); }
        }
        for (const [id, marker] of this.clusters) {
            if (!seenClusters.has(id)) { marker.remove(); this.clusters.delete(id); }
        }
    }

    drawPoint(agent, lat, lon) {
        const color = agentColor(agent, this.colorBy);
        let marker = this.points.get(agent.id);
        if (!marker) {
            marker = L.circleMarker([lat, lon], {
                renderer: this.renderer, radius: RADIUS[agent.category] || 5,
                color: "#ffffff", weight: 1, fillColor: color, fillOpacity: 0.95,
            }).addTo(this.map);
            marker.on("click", () => this.onSelect(agent.id));
            marker.on("mouseover", () => {
                if (!marker.getTooltip()) marker.bindTooltip(agent.id, { direction: "top", offset: [0, -6] });
                marker.openTooltip();
            });
            marker.fillColorNow = color;
            this.points.set(agent.id, marker);
            return;
        }
        marker.setLatLng([lat, lon]);
        if (marker.fillColorNow !== color) {
            marker.setStyle({ fillColor: color });
            marker.fillColorNow = color;
        }
    }

    // A cluster: a ring split by the colours of what it holds, with the number of agents.
    drawCluster(feature, lat, lon) {
        const counts = feature.properties.counts;
        const total = feature.properties.point_count;
        const colors = palette(this.colorBy);
        let angle = 0;
        const stops = [];
        for (const key of Object.keys(colors)) {
            if (!counts[key]) continue;
            const next = angle + (counts[key] / total) * 360;
            stops.push(`${colors[key].color} ${angle}deg ${next}deg`);
            angle = next;
        }
        const size = total < 100 ? 34 : total < 1000 ? 42 : 50;
        const html = `<div class="sf-cluster" style="width:${size}px;height:${size}px;` +
            `background:conic-gradient(${stops.join(",")})"><span>${feature.properties.point_count_abbreviated}</span></div>`;
        let marker = this.clusters.get(feature.id);
        if (!marker) {
            marker = L.marker([lat, lon], { icon: this.clusterIcon(html, size) }).addTo(this.map);
            marker.on("click", () => {
                const zoom = this.index.getClusterExpansionZoom(feature.id);
                this.map.setView([lat, lon], Math.min(zoom, 19));
            });
            marker.html = html;
            this.clusters.set(feature.id, marker);
            return;
        }
        marker.setLatLng([lat, lon]);
        if (marker.html !== html) {
            marker.setIcon(this.clusterIcon(html, size));
            marker.html = html;
        }
    }

    clusterIcon(html, size) {
        return L.divIcon({ html, className: "", iconSize: [size, size] });
    }

    routeStyle(id) {
        const agent = this.byId.get(id);
        const selected = id === this.selectedId;
        return {
            color: agent ? agentColor(agent, this.colorBy) : "#868e96",
            weight: selected ? 5 : 2,
            opacity: selected ? 0.95 : 0.5,
        };
    }

    // The transports and vehicles on screen (also those inside a cluster), and the selected agent.
    routeCandidates() {
        if (!this.showRoutes) return { ids: this.selectedId ? [this.selectedId] : [], tooMany: false };
        const bounds = this.map.getBounds();
        const ids = this.agents
            .filter((a) => ROUTE_CATEGORIES.has(a.category) && a.position && bounds.contains(a.position))
            .map((a) => a.id);
        const tooMany = ids.length > MAX_ROUTES;
        const chosen = tooMany ? [] : ids;
        if (this.selectedId && !chosen.includes(this.selectedId)) chosen.push(this.selectedId);
        return { ids: chosen, tooMany };
    }

    // Asks the simulator for the routes that changed and draws them. Called every few seconds.
    async updateRoutes() {
        if (this.routesBusy) return;
        this.routesBusy = true;
        try {
            const { ids, tooMany } = this.routeCandidates();
            this.onRoutesNotice(tooMany);
            const wanted = new Set(ids);
            for (const [id, route] of this.routes) {
                if (!wanted.has(id)) {
                    if (route.line) route.line.remove();
                    this.routes.delete(id);
                }
            }
            if (!ids.length) return;
            const known = {};
            for (const [id, route] of this.routes) known[id] = route.signature;
            const { routes } = await api.routes(ids, known);
            for (const [id, route] of Object.entries(routes)) {
                const old = this.routes.get(id);
                if (old && old.line) old.line.remove();
                // An agent without a route keeps its (empty) signature, so it is not sent again.
                const line = route.path
                    ? L.polyline(route.path, Object.assign(
                        { renderer: this.renderer, interactive: false }, this.routeStyle(id),
                    )).addTo(this.map)
                    : null;
                this.routes.set(id, { signature: route.signature, line });
            }
        } finally {
            this.routesBusy = false;
        }
    }
}
