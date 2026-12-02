import { useState } from "react"
import { PaymentEventSessionCreatedData } from "../contracts"
import { Button } from "./ui/button"
import { formatMoney } from "../utils/math"

interface StripePaymentButtonProps {
  paymentSession: PaymentEventSessionCreatedData
}

// Opens Stripe's hosted Checkout page in a new tab. This tab keeps its socket,
// so it hears the trip complete when Stripe's webhook confirms the payment;
// the Checkout tab only sees the redirect, which proves nothing on its own.
export const StripePaymentButton = ({ paymentSession }: StripePaymentButtonProps) => {
  const [opened, setOpened] = useState(false)

  const handlePayment = () => {
    window.open(paymentSession.url, "_blank", "noopener")
    setOpened(true)
  }

  return (
    <div className="flex flex-col gap-2">
      <Button onClick={handlePayment} className="w-full">
        {opened ? "Reopen checkout" : `Pay ${formatMoney(paymentSession.amountCents, paymentSession.currency)}`}
      </Button>
      {opened && (
        <p className="text-sm text-gray-500 text-center">
          Waiting for Stripe to confirm the payment…
        </p>
      )}
    </div>
  )
}
