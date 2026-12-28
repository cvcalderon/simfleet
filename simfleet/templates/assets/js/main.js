// Live Simulator: start of the page. It asks the simulator for its data, draws the map and the
// panels, and polls the state of the simulation and its agents.
import { html, render, useState, useEffect } from "../vendor/preact-htm/preact-htm.module.js";
import { api, poll } from "./api.js";
import { MAP_STYLES, MapView } from "./map.js";
import { Banner, Controls, Detail, Header, Legend, Sidebar } from "./panels.js";

// Routes are asked every ROUTES_EVERY polls, and the details of the selected agent every
// DETAIL_EVERY polls (a poll is 0.5 s or more).
const ROUTES_EVERY = 4;
const DETAIL_EVERY = 2;
// Failed polls in a row before the connection is considered lost.
const LOST_AFTER = 2;

// The state of the page. The panels are drawn again after each change (update()).
const store = {
    sim: null,
    status: {},
    agents: [],
    selectedId: null,
    detail: null,
    colorBy: "category",
    clustering: true,
    showRoutes: true,
    routesNotice: false,
    search: "",
    open: {},
    connection: "ok",
};
// The map style is remembered by the browser; it may not keep it (private window). Grey by default.
function savedMapStyle() {
    try {
        const style = localStorage.getItem("simfleet.mapStyle");
        return MAP_STYLES.includes(style) ? style : "grey";
    } catch (error) {
        return "grey";
    }
}

function saveMapStyle(mapStyle) {
    try {
        localStorage.setItem("simfleet.mapStyle", mapStyle);
    } catch (error) {
        // the style is kept until the page is closed
    }
}

let redraw = () => {};
let mapView = null;

function update(changes) {
    Object.assign(store, changes);
    redraw();
}

async function loadDetail() {
    const id = store.selectedId;
    if (!id) return;
    try {
        const detail = await api.agent(id);
        if (store.selectedId === id) update({ detail });
    } catch (error) {
        if (store.selectedId !== id) return;
        if (error.status === 404) update({ detail: { id, missing: true } });
        else if (store.connection === "lost") update({ detail: { id, unavailable: true } });
    }
}

function select(id) {
    update({ selectedId: id, detail: id ? { id, status: "…" } : null });
    if (mapView) mapView.setSelected(id);
    loadDetail();
}

let polls = 0;
let failures = 0;
let stopPolling = null;

async function tick() {
    let data;
    try {
        data = await api.agents();
    } catch (error) {
        failures += 1;
        if (failures >= LOST_AFTER) connectionLost();
        return;
    }
    failures = 0;
    polls += 1;
    if (data.icons_count > Object.keys(store.sim.icons).length) {
        update({ sim: await api.simulation() });
    }
    update({ status: data, agents: data.agents });
    mapView.update(data.agents);
    if (polls % ROUTES_EVERY === 0) mapView.updateRoutes();
    if (polls % DETAIL_EVERY === 0) loadDetail();
}

// The simulator closes when the simulation ends. The page keeps what it showed and checks
// every few seconds whether a new simulation has started (then it reloads).
function connectionLost() {
    if (stopPolling) stopPolling();
    update({ connection: "lost" });
    const check = setInterval(async () => {
        try {
            await api.simulation();
            clearInterval(check);
            window.location.reload();
        } catch (error) { /* still closed */ }
    }, 3000);
}

async function run() {
    await api.run();
    tick();
}

async function stop() {
    await api.stop();
    tick();
}

function App() {
    const [, setVersion] = useState(0);
    redraw = () => setVersion((v) => v + 1);
    useEffect(() => {
        mapView = new MapView(document.getElementById("sf-map"), {
            center: store.sim.center,
            zoom: store.sim.zoom,
            mapStyle: savedMapStyle(),
            onMapStyle: saveMapStyle,
            onSelect: select,
            onRoutesNotice: (routesNotice) => {
                if (routesNotice !== store.routesNotice) update({ routesNotice });
            },
        });
        stopPolling = poll(tick, 500);
    }, []);
    const s = store;
    return html`
        <${Header} status=${s.status} connection=${s.connection} />
        <div class="sf-body">
            <${Sidebar} agents=${s.agents}
                controls=${html`<${Controls} status=${s.status} connection=${s.connection} onRun=${run} onStop=${stop} />`} colorBy=${s.colorBy} selectedId=${s.selectedId}
                search=${s.search} open=${s.open}
                onSearch=${(search) => update({ search })}
                onToggle=${(category) => update({ open: { ...s.open, [category]: !s.open[category] } })}
                onSelect=${(id) => { select(id); mapView.centerOn(id); }} />
            <main class="sf-main">
                <div id="sf-map"></div>
                <${Legend} agents=${s.agents} colorBy=${s.colorBy} showRoutes=${s.showRoutes}
                    routesNotice=${s.routesNotice} clustering=${s.clustering}
                    onClustering=${(clustering) => { update({ clustering }); mapView.setClustering(clustering); }}
                    onColorBy=${(colorBy) => { update({ colorBy }); mapView.setColorBy(colorBy); }}
                    onRoutes=${(showRoutes) => { update({ showRoutes }); mapView.setShowRoutes(showRoutes); }} />
                <${Detail} detail=${s.detail} icons=${s.sim.icons}
                    onClose=${() => select(null)} onCenter=${() => mapView.centerOn(s.selectedId)} />
                <${Banner} connection=${s.connection} lastState=${s.status.state} />
            </main>
        </div>
    `;
}

async function start() {
    const root = document.getElementById("sf-app");
    try {
        const sim = await api.simulation();
        document.title = sim.name ? `${sim.name} · SimFleet` : "SimFleet";
        update({ sim, status: sim });
    } catch (error) {
        root.textContent = "The simulation is not available. Is SimFleet running?";
        return;
    }
    render(html`<${App} />`, root);
}

start();
