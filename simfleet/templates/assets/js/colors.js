// Colours of the agents, by category or by phase of their status.

export const CATEGORIES = {
    transport: { label: "Transports", color: "#f08c00" },
    customer: { label: "Customers", color: "#1c7ed6" },
    vehicle: { label: "Vehicles", color: "#7048e8" },
    station: { label: "Stations", color: "#2f9e44" },
    stop: { label: "Stops", color: "#0c8599" },
    manager: { label: "Fleet managers", color: "#868e96" },
};

export const PHASES = {
    waiting: { label: "Waiting", color: "#fab005" },
    moving: { label: "Moving", color: "#1c7ed6" },
    service: { label: "In service", color: "#ae3ec9" },
    done: { label: "Done", color: "#2f9e44" },
    failed: { label: "Failed", color: "#e03131" },
    other: { label: "Other", color: "#868e96" },
};

// The palette used to colour the map, the clusters and the legend ("category" or "phase").
export function palette(colorBy) {
    return colorBy === "phase" ? PHASES : CATEGORIES;
}

export function agentColor(agent, colorBy) {
    const entry = palette(colorBy)[colorBy === "phase" ? agent.phase : agent.category];
    return entry ? entry.color : "#868e96";
}
