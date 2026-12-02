
export function convertSecondsToMinutes(seconds: number) {
  return `${Math.floor(seconds / 60)} minutes`
}

export function convertMetersToKilometers(meters: number) {
  return `${(meters / 1000).toFixed(2)} km`
}
// Stripe amounts are in the currency's smallest unit (cents for USD).
export function formatMoney(amountCents: number, currency: string) {
  return new Intl.NumberFormat("en-US", { style: "currency", currency: currency.toUpperCase() }).format(amountCents / 100)
}
