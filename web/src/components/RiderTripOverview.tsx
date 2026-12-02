import { RouteFare, TripPreview, Driver } from "../types"
import { DriverList } from "./DriversList"
import { Card } from "./ui/card"
import { Button } from "./ui/button"
import { convertMetersToKilometers, convertSecondsToMinutes, formatMoney } from "../utils/math"
import { Skeleton } from "./ui/skeleton"
import { TripOverviewCard } from "./TripOverviewCard"
import { StripePaymentButton } from "./StripePaymentButton"
import { DriverCard } from "./DriverCard"
import { TripEvents, PaymentEventSessionCreatedData } from "../contracts"

interface TripOverviewProps {
  trip: TripPreview | null;
  status: TripEvents | null;
  assignedDriver?: Driver | null;
  paymentSession?: PaymentEventSessionCreatedData | null;
  onPackageSelect: (carPackage: RouteFare) => void;
  onCancel: () => void;
}

export const RiderTripOverview = ({
  trip,
  status,
  assignedDriver,
  paymentSession,
  onPackageSelect,
  onCancel,
}: TripOverviewProps) => {
  if (!trip) {
    return (
      <TripOverviewCard
        title="Start a trip"
        description="Click on the map to set a destination"
      />
    )
  }

  if (status === TripEvents.PaymentSessionCreated && paymentSession) {
    return (
      <TripOverviewCard
        title="Driver assigned: pay for your ride"
        description="Checkout opens in a new tab. This page updates once Stripe confirms the payment."
      >
        <div className="flex flex-col gap-4">
          <DriverCard driver={assignedDriver} />

          <div className="text-sm text-gray-500">
            <p>Fare: {formatMoney(paymentSession.amountCents, paymentSession.currency)}</p>
            <p>Trip ID: {paymentSession.tripID}</p>
            <p>Test mode: pay with card 4242 4242 4242 4242, any future date and CVC.</p>
          </div>
          <StripePaymentButton paymentSession={paymentSession} />
        </div>
      </TripOverviewCard>
    )
  }

  if (status === TripEvents.NoDriversFound) {
    return (
      <TripOverviewCard
        title="No drivers found"
        description="No drivers found for your trip, please try again later"
      >
        <Button variant="outline" className="w-full" onClick={onCancel}>
          Go back
        </Button>
      </TripOverviewCard>
    )
  }

  if (status === TripEvents.DriverAssigned) {
    return (
      <TripOverviewCard
        title="Driver assigned!"
        description="Opening a payment page for your fare..."
      >
        <div className="flex flex-col space-y-3 justify-center items-center mb-4">
          <DriverCard driver={assignedDriver} />
        </div>
        <Button variant="destructive" className="w-full" onClick={onCancel}>
          Cancel current trip
        </Button>
      </TripOverviewCard>
    )
  }

  if (status === TripEvents.Completed) {
    return (
      <TripOverviewCard
        title="Paid: trip completed"
        description={paymentSession
          ? `Stripe confirmed your payment of ${formatMoney(paymentSession.amountCents, paymentSession.currency)}. Thanks for riding!`
          : "Stripe confirmed your payment. Thanks for riding!"}
      >
        <Button variant="outline" className="w-full" onClick={onCancel}>
          Go back
        </Button>
      </TripOverviewCard>
    )
  }

  if (status === TripEvents.Cancelled) {
    return (
      <TripOverviewCard
        title="Trip cancelled!"
        description="Your trip is cancelled, please try again later"
      >
        <Button variant="outline" className="w-full" onClick={onCancel}>
          Go back
        </Button>
      </TripOverviewCard>
    )
  }

  if (status === TripEvents.Created) {
    return (
      <TripOverviewCard
        title="Looking for a driver"
        description="Your trip is confirmed! We&apos;re matching you with a driver, it should not take long."
      >
        <div className="flex flex-col space-y-3 justify-center items-center mb-4">
          <Skeleton className="h-[125px] w-[250px] rounded-xl" />
          <div className="space-y-2">
            <Skeleton className="h-4 w-[250px]" />
            <Skeleton className="h-4 w-[200px]" />
          </div>
        </div>

        <div className="flex flex-col items-center justify-center gap-2">
          {trip?.duration &&
            <h3 className="text-sm font-medium text-gray-700 mb-2">Arriving in: {convertSecondsToMinutes(trip?.duration)} at your destination ({convertMetersToKilometers(trip?.distance ?? 0)})</h3>
          }

          <Button variant="destructive" className="w-full" onClick={onCancel}>
            Cancel
          </Button>
        </div>
      </TripOverviewCard>
    )
  }

  if (trip.rideFares && trip.rideFares.length >= 0 && !trip.tripID) {
    return (
      <DriverList
        trip={trip}
        onPackageSelect={onPackageSelect}
        onCancel={onCancel}
      />
    )
  }

  return (
    <Card className="w-full md:max-w-[500px] z-[9999] flex-[0.3]">
      No trip ride fares, please refresh the page
    </Card>
  )
}