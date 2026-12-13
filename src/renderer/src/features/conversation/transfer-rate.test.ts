import { createTransferMeter, createTransferRates } from "@openbot/ui/features/conversation/transfer-rate";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

describe("transfer meter", () => {
  it("waits half a second before it names a speed", () => {
    const meter = createTransferMeter();
    expect(meter.add(0, 0)).toBeNull();
    expect(meter.add(400_000, 400)).toBeNull();
    expect(meter.add(1_000_000, 1_000)).toBe(1_000_000);
  });

  it("measures the last few seconds, not the whole transfer", () => {
    const meter = createTransferMeter();
    meter.add(0, 0);
    meter.add(10_000_000, 1_000);
    let rate: number | null = null;
    for (let at = 2_000; at <= 6_000; at += 1_000) rate = meter.add(10_000_000 + (at - 1_000) * 100, at);
    expect(rate).toBeCloseTo(100_000, -3);
  });

  it("starts over when the byte count goes back", () => {
    const meter = createTransferMeter();
    meter.add(0, 0);
    meter.add(2_000_000, 1_000);
    expect(meter.add(0, 1_100)).toBeNull();
    expect(meter.add(500_000, 1_600)).toBe(1_000_000);
  });
});

describe("transfer rates", () => {
  beforeEach(() => vi.useFakeTimers());
  afterEach(() => vi.useRealTimers());

  it("drops toward zero while no bytes arrive and stops once the transfer is gone", () => {
    const shown: (number | null)[] = [];
    let alive = true;
    const rates = createTransferRates((_id, rate) => {
      shown.push(rate);
      return alive;
    });
    rates.start("a");
    vi.advanceTimersByTime(500);
    rates.progress("a", 1_000_000);
    expect(shown.at(-1)).toBe(2_000_000);
    vi.advanceTimersByTime(4_000);
    expect(shown.at(-1)).toBe(0);
    alive = false;
    vi.advanceTimersByTime(1_000);
    const count = shown.length;
    vi.advanceTimersByTime(5_000);
    expect(shown.length).toBe(count);
    rates.dispose();
  });
});
