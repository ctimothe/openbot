// Transfer speed for upload and download progress. The speed covers the last few
// seconds, so one slow or fast moment does not swing the number, and a steady
// tick keeps it honest while no bytes arrive.

const RATE_WINDOW_MILLISECONDS = 3_000;
const MIN_RATE_MILLISECONDS = 500;
const TICK_MILLISECONDS = 1_000;

interface TransferSample {
  at: number;
  bytes: number;
}

export interface TransferMeter {
  /** Records the byte count at a moment; returns bytes per second, or null until half a second has passed. */
  add(bytes: number, at?: number): number | null;
}

export function createTransferMeter(): TransferMeter {
  const samples: TransferSample[] = [];
  return {
    add(bytes, at = Date.now()) {
      const last = samples.at(-1);
      if (last && (bytes < last.bytes || at < last.at)) samples.length = 0;
      samples.push({ at, bytes });
      while (samples.length > 2 && at - (samples[1]?.at ?? at) >= RATE_WINDOW_MILLISECONDS) samples.shift();
      const first = samples[0];
      if (!first || at - first.at < MIN_RATE_MILLISECONDS) return null;
      return ((bytes - first.bytes) * 1000) / (at - first.at);
    },
  };
}

/**
 * Tracks the speed of several transfers by id. `onRate` shows a new speed and
 * returns false once the transfer is gone, which stops tracking it.
 */
export function createTransferRates(onRate: (id: string, rate: number | null) => boolean) {
  const meters = new Map<string, { meter: TransferMeter; bytes: number }>();
  let ticker: ReturnType<typeof setInterval> | undefined;
  const show = (id: string, rate: number | null) => {
    if (!onRate(id, rate)) meters.delete(id);
  };
  const sync = () => {
    if (meters.size > 0 && ticker === undefined) {
      ticker = setInterval(() => {
        for (const [id, entry] of meters) show(id, entry.meter.add(entry.bytes));
        sync();
      }, TICK_MILLISECONDS);
    } else if (meters.size === 0 && ticker !== undefined) {
      clearInterval(ticker);
      ticker = undefined;
    }
  };
  // Starting shows nothing: the caller has just set its own speed to null, and a
  // store write may not be readable in the same tick.
  const start = (id: string, bytes = 0) => {
    const meter = createTransferMeter();
    meter.add(bytes);
    meters.set(id, { meter, bytes });
    sync();
  };
  return {
    start,
    progress(id: string, bytes: number) {
      const entry = meters.get(id);
      if (!entry) {
        start(id, bytes);
        return;
      }
      entry.bytes = bytes;
      show(id, entry.meter.add(bytes));
      sync();
    },
    end(id: string) {
      meters.delete(id);
      sync();
    },
    dispose() {
      meters.clear();
      sync();
    },
  };
}
