<?php

namespace Arttecs\Murmur\Server;

use InvalidArgumentException;

/**
 * Collect counters and read live gauges for a single server process.
 */
class Metrics
{
    /**
     * Counter descriptions in exposition order, with their label requirements.
     */
    protected const COUNTERS = [
        'murmur_connections_opened_total' => ['SSE connections accepted.', false],
        'murmur_connections_closed_total' => ['SSE connections that ended.', false],
        'murmur_connections_rejected_total' => ['SSE requests rejected by HTTP status.', true],
        'murmur_slow_consumers_total' => ['Connections closed after exceeding the output buffer limit.', false],
        'murmur_events_received_total' => ['Events delivered by the event log to the hub.', false],
        'murmur_events_sent_total' => ['Live and replayed event frames written to connections.', false],
        'murmur_bytes_sent_total' => ['Bytes of SSE output written to connections.', false],
        'murmur_replays_total' => ['Connections that requested replay with a cursor.', false],
        'murmur_replay_failures_total' => ['Subscriptions whose tail sample, replay query, or initial release failed.', false],
        'murmur_replayed_events_total' => ['Event frames written from replay.', false],
        'murmur_gaps_total' => ['Murmur gap frames written to connections.', false],
        'murmur_publish_requests_total' => ['HTTP publish responses by status.', true],
        'murmur_whispers_total' => ['Whisper responses by status.', true],
        'murmur_whispers_delivered_total' => ['Whisper frames delivered to subscribers.', false],
        'murmur_whispers_dropped_total' => ['Whispers dropped by reason.', true],
        'murmur_subscription_changes_total' => ['Subscription change responses by status.', true],
        'murmur_presence_joins_total' => ['Presence entries joined.', false],
        'murmur_presence_leaves_total' => ['Presence entries removed.', false],
        'murmur_presence_failures_total' => ['Failed attempts to join presence.', true],
        'murmur_relay_timeouts_total' => ['Subscription relay requests whose reply deadline elapsed.', false],
        'murmur_subscription_changes_served_total' => ['Subscription changes served by path.', true],
        'murmur_event_loop_lag_exceeded_total' => ['Event loop lag measurements above the warning threshold.', false],
        'murmur_lifecycle_dropped_total' => ['Connection lifecycle records discarded or left unacknowledged when the worker stops.', false],
        'murmur_lifecycle_sent_total' => ['Connection lifecycle records handed to the worker.', false],
        'murmur_gc_collected_cycles_total' => ['Cycles collected by scheduled PHP garbage collection.', false],
        'murmur_errors_total' => ['Errors reported, including rate-limited reports.', false],
    ];

    /**
     * Names of the live gauges supplied by the server.
     */
    protected const GAUGES = [
        'murmur_relay_healthy',
        'murmur_presence_entries',
        'murmur_connections',
        'murmur_sockets',
        'murmur_topics',
        'murmur_uptime_seconds',
        'murmur_memory_bytes',
        'murmur_memory_peak_bytes',
        'murmur_event_loop_lag_seconds',
    ];

    /**
     * The counter series indexed by metric name and canonical label set.
     *
     * @var array<string, array<string, array{labels: array<string, string>, value: int}>>
     */
    protected array $counters = [];

    /**
     * The live gauge readers indexed by metric name.
     *
     * @var array<string, array{help: string, read: callable(): (int|float)}>
     */
    protected array $gauges = [];

    /**
     * Initialize every unlabeled counter to zero.
     */
    public function __construct()
    {
        foreach (static::COUNTERS as $name => $definition) {
            if (! $definition[1]) {
                $this->increment($name, 0);
            }
        }
    }

    /**
     * List the names of all metrics supplied by the server.
     *
     * @return list<string>
     */
    public static function names(): array
    {
        return [...array_keys(static::COUNTERS), ...static::GAUGES];
    }

    /**
     * Add to the counter for the given label set.
     *
     * @param  array<string, string>  $labels
     *
     * @throws InvalidArgumentException
     */
    public function increment(string $name, int $by = 1, array $labels = []): void
    {
        if (! isset(static::COUNTERS[$name])) {
            throw new InvalidArgumentException("Unknown Murmur counter [{$name}].");
        }

        $key = '';

        if ($labels !== []) {
            ksort($labels, SORT_STRING);
            $key = serialize($labels);
        }

        $this->counters[$name][$key] ??= ['labels' => $labels, 'value' => 0];
        $this->counters[$name][$key]['value'] += $by;
    }

    /**
     * Register a gauge to read when collecting a snapshot.
     *
     * @param  callable(): (int|float)  $read
     */
    public function gauge(string $name, string $help, callable $read): void
    {
        $this->gauges[$name] = compact('help', 'read');
    }

    /**
     * Read all counter series and live gauges in exposition order.
     *
     * @return list<array{name: string, type: 'counter'|'gauge', help: string, labels: array<string, string>, value: int|float}>
     */
    public function snapshot(): array
    {
        $samples = [];

        foreach (static::COUNTERS as $name => [$help]) {
            $series = $this->counters[$name] ?? [];
            ksort($series, SORT_STRING);

            foreach ($series as ['labels' => $labels, 'value' => $value]) {
                $samples[] = ['name' => $name, 'type' => 'counter', 'help' => $help, 'labels' => $labels, 'value' => $value];
            }
        }

        foreach ($this->gauges as $name => ['help' => $help, 'read' => $read]) {
            $samples[] = ['name' => $name, 'type' => 'gauge', 'help' => $help, 'labels' => [], 'value' => $read()];
        }

        return $samples;
    }

    /**
     * Read the value of one series, or null when it has no sample yet.
     *
     * @param  array<string, string>  $labels
     */
    public function value(string $name, array $labels = []): int|float|null
    {
        ksort($labels, SORT_STRING);

        foreach ($this->snapshot() as $sample) {
            if ($sample['name'] === $name && $sample['labels'] === $labels) {
                return $sample['value'];
            }
        }

        return null;
    }

    /**
     * Format a snapshot using the Prometheus text exposition format.
     */
    public function toPrometheus(): string
    {
        $lines = [];
        $declared = [];

        foreach ($this->snapshot() as ['name' => $name, 'type' => $type, 'help' => $help, 'labels' => $labels, 'value' => $value]) {
            if (! isset($declared[$name])) {
                $declared[$name] = true;
                $lines[] = '# HELP '.$name.' '.strtr($help, ['\\' => '\\\\', "\n" => '\n']);
                $lines[] = "# TYPE {$name} {$type}";
            }

            $lines[] = static::seriesName($name, $labels)." {$value}";
        }

        return implode("\n", $lines)."\n";
    }

    /**
     * Format a series name and its sorted label set for Prometheus exposition.
     *
     * @param  array<string, string>  $labels
     */
    public static function seriesName(string $name, array $labels): string
    {
        ksort($labels, SORT_STRING);
        $pairs = [];

        foreach ($labels as $label => $text) {
            $pairs[] = $label.'="'.strtr($text, ['\\' => '\\\\', '"' => '\"', "\n" => '\n']).'"';
        }

        return $pairs === [] ? $name : $name.'{'.implode(',', $pairs).'}';
    }
}
