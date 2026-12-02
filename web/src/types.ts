export interface Trip {
    id: string;
    userID: string;
    status: string;
    selectedFare: RouteFare;
    route: Route;
    driver?: Driver;
    trip: Trip;
}

export interface RequestRideProps {
    pickup: [number, number],
    destination: [number, number],
}

export interface Coordinate {
    latitude: number,
    longitude: number,
}

export interface Route {
    geometry: {
        coordinates: Coordinate[]
    }[],
    duration: number,
    distance: number,
}

export enum CarPackageSlug {
    SEDAN = "sedan",
    SUV = "suv",
    VAN = "van",
    LUXURY = "luxury",
}

export interface RouteFare {
    id: string,
    packageSlug: CarPackageSlug,
    basePrice: number,
    totalPriceInCents?: number,
    expiresAt: Date,
    route: Route,
}


export interface HTTPTripStartResponse {
    tripID: string;
}

export interface TripPreview {
    tripID: string,
    route: [number, number][],
    rideFares: RouteFare[],
    duration: number,
    distance: number,
}


// A driver near the rider, as the gateway streams them: where the car is,
// not who drives it.
export interface NearbyDriver {
    id: string;
    location: Coordinate;
    geohash: string;
    packageSlug: string;
}

export interface Driver {
    id: string;
    location: Coordinate;
    geohash: string;
    name: string;
    profilePicture: string;
    carPlate: string;
}

// A trip as the ops map sees it (GET /ops/trips).
export interface OpsTrip {
    id: string;
    riderID: string;
    packageSlug: CarPackageSlug;
    pickup: Coordinate | null;
    route: Coordinate[] | null;
    status: "requested" | "assigned" | "no_drivers" | "completed";
    driverID?: string;
    requestedAt: string;
    assignedAt?: string;
}

// One reported position, as it was produced to Kafka.
export interface DriverPosition {
    driverID: string;
    packageSlug: CarPackageSlug;
    latitude: number;
    longitude: number;
    at: string;
}
