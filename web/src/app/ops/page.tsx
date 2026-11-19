"use client"

import dynamic from 'next/dynamic';

// MapLibre and deck.gl need the browser's WebGL, so the map renders only on
// the client.
const OpsMap = dynamic(() => import('../../components/ops/OpsMap'), { ssr: false });

export default function OpsPage() {
  return <OpsMap />;
}
