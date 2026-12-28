/** Long enough that the moment between two files hardly shows. */
const WINDOW_MS = 4000
/** Less than this says little about the speed. */
const ENOUGH_MS = 300

/** Bytes per second over the last few seconds, however often progress is reported. */
export class SpeedMeter {
  private samples: { at: number; bytes: number }[] = []
  private now = 0

  add(at: number, bytes: number): number {
    const last = this.samples[this.samples.length - 1]
    // Bytes that were given back, or a long silence: measure anew, and show the last speed until then.
    if (last && (bytes < last.bytes || at < last.at || at - last.at > WINDOW_MS)) this.samples = []
    this.samples.push({ at, bytes })
    while (this.samples.length > 2 && at - this.samples[1].at >= WINDOW_MS) this.samples.shift()
    const first = this.samples[0]
    if (at - first.at >= ENOUGH_MS) this.now = ((bytes - first.bytes) / (at - first.at)) * 1000
    return this.now
  }

  clear(): number {
    this.samples = []
    this.now = 0
    return 0
  }
}
