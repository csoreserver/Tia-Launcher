import { describe, expect, it } from 'vitest'
import { SpeedMeter } from '../../src/renderer/src/speedMeter'

function run(reports: [number, number][]): number[] {
  const meter = new SpeedMeter()
  return reports.map(([at, bytes]) => meter.add(at, bytes))
}

describe('download speed', () => {
  it('counts reports in quick succession', () => {
    const speeds = run(Array.from({ length: 1000 }, (_, n) => [n * 2, n * 2000]))
    for (const speed of speeds.slice(200)) expect(speed).toBeCloseTo(1e6, 0)
  })
  it('is not emptied or jolted by a pause between two files', () => {
    const speeds = run(Array.from({ length: 100 }, (_, n) => [n * 100 + Math.floor(n / 20) * 500, n * 100_000]))
    for (const speed of speeds.slice(10)) {
      expect(speed).toBeGreaterThan(0.7e6)
      expect(speed).toBeLessThan(1.01e6)
    }
  })
  it('keeps the last speed when bytes are given back or nothing came for long', () => {
    expect(run([[0, 0], [1000, 1000], [1100, 500], [1200, 600]])).toEqual([0, 1000, 1000, 1000])
    expect(run([[0, 0], [1000, 1000], [9000, 1000], [10000, 3000]])).toEqual([0, 1000, 1000, 2000])
  })
})
