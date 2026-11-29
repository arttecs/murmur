/** The wrapper the server puts around every event payload. */
export interface Envelope {
  /** The topic the event was published to. */
  topic: string
  /** The event payload. */
  data: unknown
  exceptTab?: string
  whisper?: true
  member?: string
}

/** Parses an event envelope, returning undefined when it is malformed. */
export function parseEnvelope(raw: string): Envelope | undefined {
  let envelope: unknown
  try {
    envelope = JSON.parse(raw)
  } catch {
    return undefined
  }
  if (
    envelope === null || typeof envelope !== 'object' ||
    !('topic' in envelope) || typeof envelope.topic !== 'string' ||
    !('data' in envelope)
  ) {
    return undefined
  }
  const event: Envelope = { topic: envelope.topic, data: envelope.data }
  if ('except_tab' in envelope && typeof envelope.except_tab === 'string' && /^[a-f0-9]{16}$/.test(envelope.except_tab)) {
    event.exceptTab = envelope.except_tab
  }
  if ('whisper' in envelope && envelope.whisper === true) {
    event.whisper = true
    if ('member' in envelope && typeof envelope.member === 'string') event.member = envelope.member
  }
  return event
}
