/** Matches the complete IMF-fixdate syntax before passing a timestamp to Date.parse. */
const imfFixdate = /^(Mon|Tue|Wed|Thu|Fri|Sat|Sun), [0-9]{2} (Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec) [0-9]{4} [0-9]{2}:[0-9]{2}:[0-9]{2} GMT(?![\s\S])/

/** Converts Retry-After delay-seconds or an IMF-fixdate to a delay in milliseconds. */
export function retryAfterDelay(header: string | null): number {
  const value = header?.trim() ?? ''
  if (/^\d+$/.test(value)) {
    return Number(value) * 1000
  }
  if (!imfFixdate.test(value)) {
    return 0
  }

  const utc = value.replace('23:59:60 GMT', '23:59:59 GMT')
  const time = Date.parse(utc)
  if (new Date(time).toUTCString() !== utc) {
    return 0
  }
  return Math.max(0, time + (utc === value ? 0 : 1000) - Date.now())
}
