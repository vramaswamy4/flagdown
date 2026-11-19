import { useEffect, useState } from 'react';
import { API_URL, PROMETHEUS_URL, WEBSOCKET_URL } from '../constants';
import { DriverPosition, NearbyDriver, OpsTrip } from '../types';

// Every driver the gateway has heard from in the last 30 seconds, refreshed
// every 2 seconds over /ws/ops. Reconnects if the gateway restarts.
export function useOpsDrivers() {
  const [drivers, setDrivers] = useState<NearbyDriver[]>([]);
  const [connected, setConnected] = useState(false);

  useEffect(() => {
    let ws: WebSocket | null = null;
    let retry: ReturnType<typeof setTimeout> | undefined;
    let stopped = false;

    const connect = () => {
      ws = new WebSocket(`${WEBSOCKET_URL}/ops`);
      ws.onopen = () => setConnected(true);
      ws.onmessage = (event) => {
        const msg = JSON.parse(event.data);
        if (msg?.type === 'ops.drivers' && Array.isArray(msg.data)) {
          setDrivers(msg.data);
        }
      };
      ws.onclose = () => {
        setConnected(false);
        if (!stopped) retry = setTimeout(connect, 2000);
      };
    };
    connect();

    return () => {
      stopped = true;
      clearTimeout(retry);
      ws?.close();
    };
  }, []);

  return { drivers, connected };
}

// Trips requested in the last `minutes`, newest first, polled every 5 seconds.
export function useRecentTrips(minutes: number) {
  const [trips, setTrips] = useState<OpsTrip[]>([]);

  useEffect(() => {
    let stopped = false;
    const load = async () => {
      try {
        const res = await fetch(`${API_URL}/ops/trips?minutes=${minutes}`);
        const body = await res.json();
        if (!stopped && Array.isArray(body?.data)) setTrips(body.data);
      } catch {
        // The gateway is restarting; the next poll will catch up.
      }
    };
    load();
    const timer = setInterval(load, 5000);
    return () => {
      stopped = true;
      clearInterval(timer);
    };
  }, [minutes]);

  return trips;
}

export interface OpsStats {
  driversOnline: number | null;
  matchesPerMinute: number | null;
  matchP95Ms: number | null;
  consumerLag: number | null;
  positionsPerSecond: number | null;
}

const STAT_QUERIES: Record<keyof OpsStats, string> = {
  driversOnline: 'sum(flagdown_websockets_open{role="driver"})',
  matchesPerMinute: 'sum(rate(flagdown_matches_total{outcome="offered"}[5m])) * 60',
  matchP95Ms: 'histogram_quantile(0.95, sum by (le) (rate(flagdown_match_latency_seconds_bucket[15m]))) * 1000',
  consumerLag: 'sum(flagdown_kafka_consumer_lag)',
  positionsPerSecond: 'sum(rate(flagdown_positions_applied_total[1m]))',
};

// The ops panel's numbers, from the Prometheus HTTP API every 5 seconds.
// A query with no data (nothing matched yet) reads as null, shown as a dash.
export function useOpsStats() {
  const [stats, setStats] = useState<OpsStats | null>(null);
  const [error, setError] = useState(false);

  useEffect(() => {
    let stopped = false;
    const query = async (q: string): Promise<number | null> => {
      const res = await fetch(`${PROMETHEUS_URL}/api/v1/query?query=${encodeURIComponent(q)}`);
      const body = await res.json();
      const value = body?.data?.result?.[0]?.value?.[1];
      const n = value === undefined ? NaN : Number(value);
      return Number.isFinite(n) ? n : null;
    };
    const load = async () => {
      try {
        const entries = await Promise.all(
          (Object.keys(STAT_QUERIES) as (keyof OpsStats)[]).map(async (k) => [k, await query(STAT_QUERIES[k])] as const),
        );
        if (!stopped) {
          setStats(Object.fromEntries(entries) as unknown as OpsStats);
          setError(false);
        }
      } catch {
        if (!stopped) setError(true);
      }
    };
    load();
    const timer = setInterval(load, 5000);
    return () => {
      stopped = true;
      clearInterval(timer);
    };
  }, []);

  return { stats, error };
}

// One trip's driver positions, read back from Kafka by the gateway.
export function useReplay(tripID: string | null) {
  const [positions, setPositions] = useState<DriverPosition[] | null>(null);
  const [trip, setTrip] = useState<OpsTrip | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);

  useEffect(() => {
    setPositions(null);
    setTrip(null);
    setError(null);
    if (!tripID) return;

    let stopped = false;
    setLoading(true);
    fetch(`${API_URL}/ops/trips/${encodeURIComponent(tripID)}/replay`)
      .then((res) => res.json())
      .then((body) => {
        if (stopped) return;
        if (body?.error) {
          setError(body.error.message);
        } else {
          setTrip(body.data.trip);
          setPositions(body.data.positions);
        }
      })
      .catch(() => !stopped && setError('Could not reach the gateway'))
      .finally(() => !stopped && setLoading(false));
    return () => {
      stopped = true;
    };
  }, [tripID]);

  return { trip, positions, error, loading };
}
