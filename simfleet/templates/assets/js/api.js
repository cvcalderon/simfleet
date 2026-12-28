// Requests to the simulator (routes /api/..., /run and /stop).

async function getJSON(url, options) {
    const response = await fetch(url, Object.assign({ cache: "no-store" }, options));
    if (!response.ok) {
        const error = new Error(`${url}: HTTP ${response.status}`);
        error.status = response.status;
        throw error;
    }
    return response.json();
}

export const api = {
    // Name, centre, zoom, icons and state: asked once (and again when new icons appear).
    simulation: () => getJSON("/api/simulation"),
    // State of the simulation and the compact list of agents: asked every poll.
    agents: () => getJSON("/api/agents"),
    // Details of one agent (its to_json, class, strategy...).
    agent: (id) => getJSON(`/api/agents/${encodeURIComponent(id)}`),
    // Routes of some agents; only the ones whose signature changed come back.
    routes: (ids, known) =>
        getJSON("/api/routes", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ ids, known }),
        }),
    run: () => getJSON("/run"),
    stop: () => getJSON("/stop"),
};

// Polls a function: waits at least `minimum` ms between calls, and twice the time the last
// call and its drawing took, so that a slow computer or a large simulation is not flooded.
export function poll(task, minimum = 500) {
    let stopped = false;
    async function step() {
        if (stopped) return;
        const start = performance.now();
        try {
            await task();
        } catch (error) {
            console.error(error);
        }
        const spent = performance.now() - start;
        window.simfleetPollMs = spent; // time of the last poll and its drawing, for measurements
        setTimeout(step, Math.max(minimum, 2 * spent));
    }
    step();
    return () => { stopped = true; };
}
