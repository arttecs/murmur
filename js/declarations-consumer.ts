import type * as Murmur from '@arttecs/murmur'
import type * as Echo from '@arttecs/murmur/echo'

export type PublicEntries = [typeof Murmur, typeof Echo]

/** Uses the live subscription options and counters through the published declarations. */
export function verifyLiveSubscriptionTypes(options: Murmur.MurmurOptions, client: Murmur.Murmur): number {
  options.subscriptionTimeoutMs = 5000
  const { subscriptionChanges, subscriptionFallbacks } = client.stats()
  return subscriptionChanges + subscriptionFallbacks
}

/** Uses the liveness configuration and counter through the published declarations. */
export function verifyLivenessTypes(options: Echo.MurmurConnectorOptions, client: Murmur.Murmur): number {
  options.heartbeatTimeoutMs = 15_000
  options.closeWhenHiddenMs = false
  options.lifecycle = false
  return client.stats().staleReconnects
}

/** Uses presence membership callbacks through both published entry points. */
export function verifyPresenceTypes(client: Murmur.Murmur, connector: Echo.MurmurConnector): Murmur.PresenceMember[] {
  const channel: Murmur.PresenceChannel = client.presence('room')
  channel.here(() => {}).joining(() => {}).leaving(() => {}).presenceError(() => {})
  connector.presenceChannel('room').here(() => {}).joining(() => {}).leaving(() => {}).error(() => {})
  connector.join('room').leave()
  return channel.members()
}

/** Uses opt-in tab sharing through both published entry points. */
export function verifyTabSharingTypes(
  options: Murmur.MurmurOptions,
  echo: Echo.MurmurConnectorOptions,
  client: Murmur.Murmur,
): Murmur.MurmurStats['sharing'] {
  options.shareAcrossTabs = true
  echo.shareAcrossTabs = { key: 'user' }
  const count: number | undefined = client.stats().tabs
  return count === undefined ? client.stats().sharing : 'leader'
}
