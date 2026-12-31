// The panels of the page, built with Preact + htm: header, sidebar, agent details, legend and
// connection notice. The map itself is plain Leaflet (map.js).
import { html } from "../vendor/preact-htm/preact-htm.module.js";
import { CATEGORIES, PHASES, agentColor, palette } from "./colors.js";
import { UNGROUPED_WARNING } from "./map.js";

// Agents listed per group in the sidebar; the search finds the rest.
const GROUP_LIMIT = 200;

export function formatTime(seconds) {
    const s = Math.max(0, Math.floor(seconds || 0));
    const h = Math.floor(s / 3600);
    const m = Math.floor((s % 3600) / 60);
    const pad = (n) => String(n).padStart(2, "0");
    return h ? `${h}:${pad(m)}:${pad(s % 60)}` : `${pad(m)}:${pad(s % 60)}`;
}

function stateText(status) {
    switch (status.state) {
        case "LOADING": return "Loading";
        case "READY": return status.starting ? "Starting…" : "Ready";
        case "RUNNING": return "Running";
        case "STOPPING": return "Stopping";
        case "FINISHED": return `Finished (${status.reason})`;
        case "FAILED": return "Failed";
        default: return status.state || "—";
    }
}

export function Header({ status, connection }) {
    // The simulator closes right after STOPPING: the page shows that it finished.
    if (connection === "lost" && status.state === "STOPPING") status = { ...status, state: "FINISHED" };
    const progress = status.max_time ? Math.min(100, (100 * status.time) / status.max_time) : null;
    return html`
        <header class="sf-header">
            <div class="sf-brand">SimFleet</div>
            <div class="sf-header-right">
                <div class="sf-state sf-state-${(status.state || "").toLowerCase()}">${stateText(status)}</div>
                <div class="sf-time">
                    ${formatTime(status.time)}${status.max_time ? html` / ${formatTime(status.max_time)}` : ""}
                    ${progress !== null && html`<div class="sf-progress"><div style="width:${progress}%"></div></div>`}
                </div>
            </div>
        </header>
        ${status.state === "FAILED" && html`<div class="sf-error">${status.message}</div>`}
    `;
}

// Run and Stop, at the top of the sidebar.
export function Controls({ status, connection, onRun, onStop }) {
    const online = connection !== "lost";
    const canRun = online && status.state === "READY" && !status.starting;
    const canStop = online && (status.state === "READY" || status.state === "RUNNING");
    return html`
        <div class="sf-controls">
            <button class="sf-run" disabled=${!canRun} onClick=${onRun}>Run</button>
            <button class="sf-stop" disabled=${!canStop} onClick=${onStop}>Stop</button>
        </div>`;
}

export function Sidebar({ controls, agents, colorBy, selectedId, search, open, onSearch, onToggle, onSelect }) {
    const text = search.trim().toLowerCase();
    const groups = Object.keys(CATEGORIES).map((category) => {
        const all = agents.filter((a) => a.category === category);
        const matches = text ? all.filter((a) => a.id.toLowerCase().includes(text)) : all;
        return { category, all, matches };
    }).filter((g) => g.all.length);
    return html`
        <aside class="sf-sidebar">
            ${controls}
            <input class="sf-search" type="search" placeholder="Search agents…" value=${search}
                   onInput=${(e) => onSearch(e.target.value)} />
            ${groups.map(({ category, all, matches }) => {
                const isOpen = text ? matches.length > 0 : open[category];
                const shown = matches.slice(0, GROUP_LIMIT);
                return html`
                    <section class="sf-group" key=${category}>
                        <button class="sf-group-title" onClick=${() => onToggle(category)}>
                            <span class="sf-dot" style="background:${CATEGORIES[category].color}"></span>
                            ${CATEGORIES[category].label}
                            <span class="sf-count">${text ? `${matches.length} / ${all.length}` : all.length}</span>
                            <span class="sf-caret">${isOpen ? "▾" : "▸"}</span>
                        </button>
                        ${isOpen && html`
                            <ul>
                                ${shown.map((a) => html`
                                    <li key=${a.id} class=${a.id === selectedId ? "selected" : ""}
                                        onClick=${() => onSelect(a.id)} title=${a.status || ""}>
                                        <span class="sf-dot" style="background:${agentColor(a, colorBy)}"></span>
                                        <span class="sf-id">${a.id}</span>
                                        <span class="sf-phase">${(PHASES[a.phase] || PHASES.other).label}</span>
                                    </li>`)}
                            </ul>
                            ${matches.length > shown.length && html`
                                <div class="sf-more">and ${matches.length - shown.length} more: use the search</div>`}
                        `}
                    </section>`;
            })}
        </aside>
    `;
}

// Fields of the details panel, in this order; the other fields of to_json() follow.
const DETAIL_FIELDS = [
    ["category", "Category"], ["fleet_type", "Fleet type"], ["class", "Class"],
    ["strategy", "Strategy"], ["status", "Status"], ["position", "Position"],
    ["dest", "Destination"], ["distance", "Distance (m)"], ["speed", "Speed (km/h)"],
];
const HIDDEN_FIELDS = new Set(["id", "label", "icon", "path", "phase"]);

function formatValue(value) {
    if (value === null || value === undefined || value === "") return "—";
    if (Array.isArray(value) && value.length === 2 && value.every((v) => typeof v === "number")) {
        return `${value[0].toFixed(5)}, ${value[1].toFixed(5)}`;
    }
    if (typeof value === "number") return Number.isInteger(value) ? String(value) : value.toFixed(2);
    if (typeof value === "object") return JSON.stringify(value);
    return String(value);
}

export function Detail({ detail, icons, onClose, onCenter }) {
    if (!detail) return null;
    if (detail.missing || detail.unavailable) {
        return html`
            <div class="sf-detail">
                <div class="sf-detail-head"><strong>${detail.id}</strong>
                    <button class="sf-close" onClick=${onClose} title="Close">×</button></div>
                <p class="sf-muted">${detail.missing
                    ? "This agent is no longer in the simulation."
                    : "The details are not available: the simulation has ended."}</p>
            </div>`;
    }
    const known = new Set(DETAIL_FIELDS.map(([key]) => key));
    const others = Object.keys(detail).filter((k) => !known.has(k) && !HIDDEN_FIELDS.has(k)).sort();
    const icon = detail.icon && icons[detail.icon];
    const phase = PHASES[detail.phase] || PHASES.other;
    return html`
        <div class="sf-detail">
            <div class="sf-detail-head">
                ${icon && html`<img src=${icon} alt="" />`}
                <strong title=${detail.label || detail.id}>${detail.id}</strong>
                <button class="sf-close" onClick=${onClose} title="Close">×</button>
            </div>
            <div class="sf-badge" style="background:${phase.color}">${phase.label}</div>
            <table>
                ${DETAIL_FIELDS.filter(([key]) => key in detail).map(([key, label]) => html`
                    <tr><th>${label}</th><td>${formatValue(detail[key])}</td></tr>`)}
                ${others.map((key) => html`<tr><th>${key}</th><td>${formatValue(detail[key])}</td></tr>`)}
            </table>
            ${detail.position && html`<button class="sf-link" onClick=${onCenter}>Center on map</button>`}
        </div>`;
}

export function Legend({ agents, colorBy, onColorBy, clustering, onClustering, showRoutes, onRoutes, routesNotice }) {
    const key = colorBy === "phase" ? "phase" : "category";
    const located = agents.filter((a) => a.position).length;
    const counts = {};
    for (const a of agents) counts[a[key]] = (counts[a[key]] || 0) + 1;
    const entries = Object.entries(palette(colorBy)).filter(([name]) => counts[name]);
    return html`
        <div class="sf-legend">
            <div class="sf-legend-row">
                <span>Colour by</span>
                <div class="sf-toggle">
                    <button class=${colorBy === "category" ? "on" : ""} onClick=${() => onColorBy("category")}>Category</button>
                    <button class=${colorBy === "phase" ? "on" : ""} onClick=${() => onColorBy("phase")}>Status</button>
                </div>
            </div>
            <ul>
                ${entries.map(([name, entry]) => html`
                    <li key=${name}><span class="sf-dot" style="background:${entry.color}"></span>
                        ${entry.label}<span class="sf-count">${counts[name]}</span></li>`)}
            </ul>
            <div class="sf-options">
                <label>
                    <input type="checkbox" checked=${clustering} onChange=${(e) => onClustering(e.target.checked)} />
                    Group agents
                </label>
                <label>
                    <input type="checkbox" checked=${showRoutes} onChange=${(e) => onRoutes(e.target.checked)} />
                    Routes
                </label>
            </div>
            ${!clustering && located > UNGROUPED_WARNING && html`
                <div class="sf-warning">${located} agents shown one by one: the map may be slow</div>`}
            ${showRoutes && routesNotice && html`<div class="sf-muted">Zoom in to see the routes</div>`}
        </div>`;
}

export function Banner({ connection, lastState }) {
    if (connection !== "lost") return null;
    const ended = ["STOPPING", "FINISHED", "FAILED"].includes(lastState);
    return html`
        <div class="sf-banner ${ended ? "ended" : "lost"}">
            ${ended
                ? "The simulation has ended. Its results are saved on disk."
                : "The connection with the simulation has been lost."}
        </div>`;
}
