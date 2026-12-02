"use client"

import { useEffect, useMemo, useState } from 'react';
import DeckGL from '@deck.gl/react';
import { AttributionControl, Map } from 'react-map-gl/maplibre';
import { H3HexagonLayer } from '@deck.gl/geo-layers';
import { PathLayer, ScatterplotLayer } from '@deck.gl/layers';
import { latLngToCell } from 'h3-js';
import 'maplibre-gl/dist/maplibre-gl.css';
import { useOpsDrivers, useOpsStats, useRecentTrips, useReplay } from '../../hooks/useOps';
import { CarPackageSlug, DriverPosition, OpsTrip } from '../../types';

// OpenFreeMap: free vector tiles with no API key.
const MAP_STYLE = 'https://tiles.openfreemap.org/styles/positron';

const INITIAL_VIEW = { latitude: 37.7749, longitude: -122.4194, zoom: 12.3, pitch: 0, bearing: 0 };

// Resolution 8 hexagons are about 0.7 km² (edges ~460 m): a few city blocks.
const H3_RESOLUTION = 8;

type RGB = [number, number, number];

const PACKAGE_COLORS: Record<string, RGB> = {
  [CarPackageSlug.SEDAN]: [37, 99, 235],
  [CarPackageSlug.SUV]: [22, 163, 74],
  [CarPackageSlug.VAN]: [217, 119, 6],
  [CarPackageSlug.LUXURY]: [147, 51, 234],
};

const DEMAND_WINDOWS = [15, 60, 240];

interface DemandCell {
  hex: string;
  count: number;
}

// Trip requests by H3 cell. Hexagons have one kind of neighbour, all the
// same distance away, so density reads the same in every direction; square
// geohash cells have edge and corner neighbours at different distances.
function demandByCell(trips: OpsTrip[]): DemandCell[] {
  const counts = new globalThis.Map<string, number>();
  for (const t of trips) {
    if (!t.pickup) continue;
    const hex = latLngToCell(t.pickup.latitude, t.pickup.longitude, H3_RESOLUTION);
    counts.set(hex, (counts.get(hex) ?? 0) + 1);
  }
  return [...counts].map(([hex, count]) => ({ hex, count }));
}

// Light yellow to deep red as a cell approaches the busiest one.
function heatColor(count: number, max: number): [number, number, number, number] {
  const t = max <= 1 ? 1 : (count - 1) / (max - 1);
  return [255, Math.round(225 - 175 * t), Math.round(140 - 110 * t), Math.round(90 + 110 * t)];
}

// Where the driver was at time ms, interpolated between reports.
function positionAt(positions: DriverPosition[], ms: number): [number, number] | null {
  if (positions.length === 0) return null;
  const times = positions.map((p) => Date.parse(p.at));
  if (ms <= times[0]) return [positions[0].longitude, positions[0].latitude];
  for (let i = 1; i < positions.length; i++) {
    if (ms <= times[i]) {
      const f = (ms - times[i - 1]) / (times[i] - times[i - 1] || 1);
      const a = positions[i - 1], b = positions[i];
      return [a.longitude + f * (b.longitude - a.longitude), a.latitude + f * (b.latitude - a.latitude)];
    }
  }
  const last = positions[positions.length - 1];
  return [last.longitude, last.latitude];
}

function formatClock(ms: number) {
  return new Date(ms).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' });
}

function ago(iso: string) {
  const s = Math.max(0, Math.round((Date.now() - Date.parse(iso)) / 1000));
  return s < 60 ? `${s}s ago` : `${Math.round(s / 60)}m ago`;
}

export default function OpsMap() {
  const { drivers, connected } = useOpsDrivers();
  const [windowMinutes, setWindowMinutes] = useState(60);
  const trips = useRecentTrips(windowMinutes);
  const { stats, error: statsError } = useOpsStats();
  // ?replay=<tripID> opens straight into a replay, so one can be linked to.
  const [replayID, setReplayID] = useState<string | null>(() => new URLSearchParams(window.location.search).get('replay'));
  const replay = useReplay(replayID);

  const demand = useMemo(() => demandByCell(trips), [trips]);
  const maxDemand = useMemo(() => Math.max(1, ...demand.map((d) => d.count)), [demand]);

  // Replay clock: from the first to the last position, played at 20x.
  const span = useMemo(() => {
    const ps = replay.positions;
    if (!ps || ps.length === 0) return null;
    return { start: Date.parse(ps[0].at), end: Date.parse(ps[ps.length - 1].at) };
  }, [replay.positions]);
  const [clock, setClock] = useState(0);
  const [playing, setPlaying] = useState(false);
  useEffect(() => {
    if (span) {
      setClock(span.start);
      setPlaying(true);
    } else {
      setPlaying(false);
    }
  }, [span]);
  useEffect(() => {
    if (!playing || !span) return;
    const step = 100;
    const timer = setInterval(() => {
      setClock((c) => {
        const next = c + step * 20;
        if (next >= span.end) {
          setPlaying(false);
          return span.end;
        }
        return next;
      });
    }, step);
    return () => clearInterval(timer);
  }, [playing, span]);

  const replaying = replayID !== null && replay.positions !== null;
  const trail = useMemo(() => {
    if (!replay.positions) return [];
    const done = replay.positions.filter((p) => Date.parse(p.at) <= clock).map((p) => [p.longitude, p.latitude] as [number, number]);
    const here = positionAt(replay.positions, clock);
    return here ? [...done, here] : done;
  }, [replay.positions, clock]);
  const replayHere = replay.positions ? positionAt(replay.positions, clock) : null;

  const layers = [
    new H3HexagonLayer<DemandCell>({
      id: 'demand',
      data: demand,
      getHexagon: (d) => d.hex,
      getFillColor: (d) => heatColor(d.count, maxDemand),
      getLineColor: [255, 255, 255, 160],
      lineWidthMinPixels: 1,
      extruded: false,
      pickable: true,
      updateTriggers: { getFillColor: [maxDemand] },
      // Dimmed while a replay is on, so the trip stands out.
      opacity: replaying ? 0.25 : 0.7,
    }),
    new ScatterplotLayer({
      id: 'drivers',
      data: replaying ? [] : drivers,
      getPosition: (d) => [d.location.longitude, d.location.latitude],
      getFillColor: (d) => PACKAGE_COLORS[d.packageSlug] ?? [100, 100, 100],
      getLineColor: [255, 255, 255],
      lineWidthMinPixels: 1.5,
      stroked: true,
      radiusUnits: 'pixels',
      getRadius: 6,
      pickable: true,
      // Positions arrive every 2 seconds; easing between them makes the fleet
      // move instead of jump.
      transitions: { getPosition: 1900 },
    }),
    ...(replaying && replay.trip
      ? [
          new PathLayer({
            id: 'replay-route',
            data: replay.trip.route ? [replay.trip.route.map((c) => [c.longitude, c.latitude])] : [],
            getPath: (d) => d,
            getColor: [100, 116, 139, 140],
            getWidth: 4,
            widthUnits: 'pixels',
          }),
          new PathLayer({
            id: 'replay-trail',
            data: trail.length > 1 ? [trail] : [],
            getPath: (d) => d,
            getColor: PACKAGE_COLORS[replay.trip.packageSlug] ?? [37, 99, 235],
            getWidth: 5,
            widthUnits: 'pixels',
            capRounded: true,
            jointRounded: true,
          }),
          new ScatterplotLayer({
            id: 'replay-points',
            data: [
              ...(replay.trip.pickup ? [{ p: [replay.trip.pickup.longitude, replay.trip.pickup.latitude], c: [15, 23, 42], r: 7 }] : []),
              ...(replayHere ? [{ p: replayHere, c: PACKAGE_COLORS[replay.trip.packageSlug] ?? [37, 99, 235], r: 9 }] : []),
            ],
            getPosition: (d) => d.p,
            getFillColor: (d) => d.c,
            getRadius: (d) => d.r,
            radiusUnits: 'pixels',
            stroked: true,
            getLineColor: [255, 255, 255],
            lineWidthMinPixels: 2,
          }),
        ]
      : []),
  ];

  // A paid trip had a driver too, so it can be replayed like an assigned one.
  const hasDriver = (t: { status: string }) => t.status === 'assigned' || t.status === 'completed';
  const assigned = trips.filter(hasDriver).length;

  return (
    <div className="relative h-screen w-screen overflow-hidden">
      <DeckGL
        initialViewState={INITIAL_VIEW}
        controller
        layers={layers}
        getTooltip={({ object, layer }) => {
          if (!object) return null;
          if (layer?.id === 'demand') return `${object.count} request${object.count === 1 ? '' : 's'}`;
          if (layer?.id === 'drivers') return `${object.id}\n${object.packageSlug}`;
          return null;
        }}
      >
        {/* Bottom left: the panel covers the right side, and the map data's
            licence needs the attribution visible. */}
        <Map mapStyle={MAP_STYLE} attributionControl={false}>
          <AttributionControl position="bottom-left" compact={false} />
        </Map>
      </DeckGL>

      <aside className="absolute right-3 top-3 bottom-3 w-[340px] flex flex-col gap-3 overflow-hidden">
        <section className="rounded-lg bg-white/95 shadow-md p-4">
          <div className="flex items-center justify-between">
            <h1 className="text-base font-semibold">Flagdown ops</h1>
            <span className={`text-xs ${connected ? 'text-green-600' : 'text-red-600'}`}>
              {connected ? '● live' : '● reconnecting'}
            </span>
          </div>
          <dl className="mt-3 grid grid-cols-2 gap-x-4 gap-y-2 text-sm">
            <Stat label="Drivers on map" value={drivers.length} />
            <Stat label="Drivers connected" value={stats?.driversOnline} />
            <Stat label="Matches / min" value={stats?.matchesPerMinute} digits={1} />
            <Stat label="Match p95" value={stats?.matchP95Ms} digits={1} unit="ms" />
            <Stat label="Positions / s" value={stats?.positionsPerSecond} digits={1} />
            <Stat label="Consumer lag" value={stats?.consumerLag} />
          </dl>
          {statsError && <p className="mt-2 text-xs text-red-600">Prometheus isn&apos;t reachable.</p>}
          <div className="mt-3 flex gap-3 text-xs text-slate-600">
            {Object.entries(PACKAGE_COLORS).map(([slug, [r, g, b]]) => (
              <span key={slug} className="flex items-center gap-1">
                <span className="inline-block h-2.5 w-2.5 rounded-full" style={{ background: `rgb(${r},${g},${b})` }} />
                {slug}
              </span>
            ))}
          </div>
        </section>

        {replayID ? (
          <section className="rounded-lg bg-white/95 shadow-md p-4 text-sm">
            <div className="flex items-center justify-between">
              <h2 className="font-semibold">Replay</h2>
              <button className="text-xs text-slate-500 hover:text-slate-900" onClick={() => setReplayID(null)}>
                close ✕
              </button>
            </div>
            <p className="mt-1 text-xs text-slate-500 break-all">
              Trip {replayID} · driver {replay.trip?.driverID ?? '…'}
            </p>
            {replay.loading && <p className="mt-2 text-slate-500">Reading positions from Kafka…</p>}
            {replay.error && <p className="mt-2 text-red-600">{replay.error}</p>}
            {span && replay.positions && (
              <>
                <input
                  type="range"
                  className="mt-3 w-full"
                  min={span.start}
                  max={span.end}
                  step={1000}
                  value={clock}
                  onChange={(e) => {
                    setPlaying(false);
                    setClock(Number(e.target.value));
                  }}
                />
                <div className="mt-1 flex items-center justify-between text-xs text-slate-600">
                  <span>{formatClock(clock)}</span>
                  <button
                    className="rounded border px-2 py-0.5 hover:bg-slate-50"
                    onClick={() => {
                      if (clock >= span.end) setClock(span.start);
                      setPlaying((p) => !p);
                    }}
                  >
                    {playing ? 'Pause' : 'Play 20×'}
                  </button>
                  <span>{formatClock(span.end)}</span>
                </div>
                <p className="mt-2 text-xs text-slate-500">
                  {replay.positions.length} positions read back from <code>driver.locations</code> by timestamp.
                </p>
              </>
            )}
            {replay.positions?.length === 0 && <p className="mt-2 text-slate-500">No positions in the trip&apos;s window.</p>}
          </section>
        ) : null}

        <section className="rounded-lg bg-white/95 shadow-md p-4 text-sm flex-1 min-h-0 flex flex-col">
          <div className="flex items-center justify-between">
            <h2 className="font-semibold">Demand</h2>
            <div className="flex gap-1">
              {DEMAND_WINDOWS.map((m) => (
                <button
                  key={m}
                  onClick={() => setWindowMinutes(m)}
                  className={`rounded px-2 py-0.5 text-xs ${m === windowMinutes ? 'bg-slate-900 text-white' : 'border hover:bg-slate-50'}`}
                >
                  {m < 60 ? `${m}m` : `${m / 60}h`}
                </button>
              ))}
            </div>
          </div>
          <p className="mt-1 text-xs text-slate-500">
            {trips.length} requests in {demand.length} hexagons; {assigned} with a driver. Pick one to replay it.
          </p>
          <ul className="mt-2 flex-1 overflow-y-auto divide-y">
            {trips.map((t) => (
              <li key={t.id}>
                <button
                  disabled={!hasDriver(t)}
                  onClick={() => setReplayID(t.id)}
                  className={`w-full py-1.5 text-left text-xs flex justify-between gap-2 ${
                    hasDriver(t) ? 'hover:bg-slate-50' : 'opacity-60 cursor-default'
                  } ${t.id === replayID ? 'bg-slate-100' : ''}`}
                >
                  <span className="truncate">
                    <span className="font-medium">{t.packageSlug}</span> · {t.id.slice(-6)}
                  </span>
                  <span className="shrink-0 text-slate-500">
                    {t.status === 'completed' ? 'paid' : t.status === 'assigned' ? 'assigned' : t.status === 'no_drivers' ? 'no drivers' : 'matching'} · {ago(t.requestedAt)}
                  </span>
                </button>
              </li>
            ))}
          </ul>
        </section>
      </aside>
    </div>
  );
}

function Stat({ label, value, digits = 0, unit }: { label: string; value: number | null | undefined; digits?: number; unit?: string }) {
  return (
    <div>
      <dt className="text-xs text-slate-500">{label}</dt>
      <dd className="font-semibold tabular-nums">
        {value === null || value === undefined ? '—' : `${value.toFixed(digits)}${unit ? ` ${unit}` : ''}`}
      </dd>
    </div>
  );
}
