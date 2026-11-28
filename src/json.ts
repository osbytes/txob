/** Event data as a store that keeps it as JSON hands it back. */
export const jsonRoundTrip = (data: unknown): unknown =>
  data === undefined ? undefined : JSON.parse(JSON.stringify(data));
