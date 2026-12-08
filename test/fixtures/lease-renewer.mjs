// Lease renewer for the worker-renewer tests. Runs in the worker thread, so it shares nothing with
// the test but what `options` carries: a SharedArrayBuffer it counts renewals in.
export const createLeaseRenewer = ({ renewals, lose = false }) => {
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
