// Lease renewal module for the worker tests. Runs in the worker thread, so it shares nothing with
// the test but what `options` carries: a SharedArrayBuffer it counts renewals in.
export const createLeaseRenewer = async ({
  renewals,
  lose = false,
  fail = false,
}) => {
  if (fail) throw new Error("connection refused");
  const count = new Int32Array(renewals);
  return {
    extendLeases: async (leases) => {
      Atomics.add(count, 0, 1);
      return lose ? leases : [];
    },
    close: () => {
      Atomics.store(count, 1, 1);
    },
  };
};
