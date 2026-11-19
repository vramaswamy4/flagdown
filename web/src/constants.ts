export const API_URL = process.env.NEXT_PUBLIC_API_URL ?? 'http://localhost:8081';
export const WEBSOCKET_URL = process.env.NEXT_PUBLIC_WEBSOCKET_URL ?? 'ws://localhost:8081/ws';
// The ops panel queries Prometheus straight from the browser; Prometheus
// answers cross-origin requests by default.
export const PROMETHEUS_URL = process.env.NEXT_PUBLIC_PROMETHEUS_URL ?? 'http://localhost:9090';

// Raster tiles for the Leaflet rider and driver maps. Carto's basemaps now
// stamp "API KEY REQUIRED" on every tile without a key; OpenStreetMap's own
// tiles need none, only attribution, and are meant for light use like this.
export const TILE_URL = 'https://tile.openstreetmap.org/{z}/{x}/{y}.png';
export const TILE_ATTRIBUTION = "&copy; <a href='https://www.openstreetmap.org/copyright'>OpenStreetMap</a> contributors";
