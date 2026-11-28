<?php

namespace Arttecs\Murmur\Server;

use Arttecs\Murmur\Server\Auth\ControlCredential;
use Arttecs\Murmur\Server\Auth\Grant;
use Arttecs\Murmur\Server\Http\HeldConnection;
use Arttecs\Murmur\Server\Sse\Frame;
use Closure;
use React\EventLoop\LoopInterface;

/**
 * Track control credentials and apply changes to locally owned streams.
 *
 * @internal
 */
class SubscriptionRegistry
{
    /** Random identifier for this server instance. */
    public readonly string $node;

    /** Open streams indexed by their server-generated handle. */
    protected array $streams = [];

    /** The rate limiter for live changes. */
    protected RateLimiter $limiter;

    /**
     * Create the registry and its node identity.
     */
    public function __construct(
        /** Server limits and signing secret. */
        protected ServerConfig $config,
        /** Hub that owns the live topic index. */
        protected Hub $hub,
        /** Loop that schedules grant expiry. */
        protected LoopInterface $loop,
        /** Counters for local changes. */
        protected ?Metrics $metrics = null,
    ) {
        $this->node = bin2hex(random_bytes(8));
        $this->limiter = new RateLimiter($config->subscriptionChangesPerMinute);
    }

    /**
     * Track a stream until close and issue its control credential.
     *
     * @param  list<string>  $topics
     * @param  list<Grant>  $grants
     * @param  Closure(): void  $expire
     */
    public function register(HeldConnection $connection, array $topics, array $grants, Closure $expire): string
    {
        $handle = bin2hex(random_bytes(16));
        $expiry = new SubscriptionExpiry($this->loop, $expire);
        $rev = 0;
        $topics = array_values(array_unique($topics));
        $expiresAt = static::coverage($topics, $grants)[2];

        $this->streams[$handle] = compact('connection', 'topics', 'grants', 'rev', 'expiry');
        $connection->onClose(function () use ($handle, $expiry): void {
            unset($this->streams[$handle]);
            $this->limiter->forget($handle);
            $expiry->schedule(null);
        });
        $expiry->schedule($expiresAt);

        return ControlCredential::issue($this->config->secret, $this->node, $handle);
    }

    /**
     * Determine whether a credential names this node.
     */
    public function owns(string $node): bool
    {
        return $node === $this->node;
    }

    /**
     * Apply an authorized revision without yielding to the event loop.
     *
     * @param  list<string>  $topics
     * @param  list<Grant>  $grants
     */
    public function apply(string $handle, int $rev, array $topics, array $grants, float $now): ChangeResult
    {
        $stream = $this->streams[$handle] ?? null;

        if ($stream === null) {
            return new ChangeResult(404, ['error' => 'connection_not_found']);
        }

        $this->metrics?->increment('murmur_subscription_changes_served_total', labels: ['path' => 'local']);
        $wait = $this->limiter->attempt($handle, $now);

        if ($wait !== null) {
            return new ChangeResult(429, retryAfter: $wait);
        }

        $connection = $stream['connection'];

        if (! $connection->isAttached()) {
            return new ChangeResult(409, ['error' => 'not_attached']);
        }

        if ($rev <= $stream['rev']) {
            return new ChangeResult(409, ['error' => 'stale_revision', 'rev' => $stream['rev'], 'topics' => $stream['topics']]);
        }

        $grants = array_values(array_filter(
            [...$stream['grants'], ...$grants],
            fn (Grant $grant): bool => $grant->topics !== [] && $grant->expiresAt > $now,
        ));
        [$topics, $denied, $expiresAt] = static::coverage(array_values(array_unique($topics)), $grants);

        if ($topics === []) {
            return new ChangeResult(422, ['error' => 'invalid_token']);
        }

        $expiry = $stream['expiry'];
        $this->streams[$handle] = compact('connection', 'topics', 'grants', 'rev', 'expiry');
        $this->hub->attach($connection, $topics);
        $expiry->schedule($expiresAt);

        $position = $this->hub->position();
        if ($position !== null) {
            $connection->sendHeartbeat($position, Frame::heartbeat($position), Frame::comment());
        }

        return new ChangeResult(200, [
            'rev' => $rev,
            'topics' => $topics,
            'denied' => $denied,
            'expires_at' => $expiresAt,
            'position' => $position === null ? null : (string) $position,
        ]);
    }

    /**
     * Partition requested topics and calculate when accepted coverage ends.
     *
     * @param  list<string>  $topics
     * @param  list<Grant>  $grants
     * @return array{list<string>, list<string>, ?int}
     */
    public static function coverage(array $topics, array $grants): array
    {
        $accepted = [];
        $denied = [];
        $expiresAt = null;
        $coverage = [];

        foreach ($grants as $grant) {
            foreach ($grant->topics as $topic) {
                $coverage[$topic] = max($coverage[$topic] ?? 0, $grant->expiresAt);
            }
        }

        foreach ($topics as $topic) {
            if (Topic::isPrivate($topic)) {
                if (! isset($coverage[$topic])) {
                    $denied[] = $topic;

                    continue;
                }

                $expiresAt = min($expiresAt ?? $coverage[$topic], $coverage[$topic]);
            }

            $accepted[] = $topic;
        }

        return [$accepted, $denied, $expiresAt];
    }
}
