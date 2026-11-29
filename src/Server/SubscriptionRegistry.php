<?php

namespace Arttecs\Murmur\Server;

use Arttecs\Murmur\Server\Auth\ControlCredential;
use Arttecs\Murmur\Server\Auth\Grant;
use Arttecs\Murmur\Server\Auth\Member;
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

    /**
     * Open streams indexed by their server-generated handle.
     *
     * @var array<string, RegisteredSubscription>
     */
    protected array $streams = [];

    /** The rate limiter for live changes. */
    protected RateLimiter $limiter;

    protected RateLimiter $whisperLimiter;

    private ConnectionCloseListener $closeListener;

    /**
     * Create the registry and its node identity.
     *
     * @param  ServerConfig  $config  Server limits and signing secret.
     * @param  Hub  $hub  Hub that owns the live topic index.
     * @param  LoopInterface  $loop  Loop that schedules grant expiry.
     */
    public function __construct(
        protected ServerConfig $config,
        protected Hub $hub,
        protected LoopInterface $loop,
        ?string $node = null,
    ) {
        $this->node = $node ?? bin2hex(random_bytes(8));
        $this->limiter = new RateLimiter($config->subscriptionChangesPerMinute);
        $this->whisperLimiter = new RateLimiter($config->whispersPerMinute, $config->maxConnections);
        $this->closeListener = new ConnectionCloseListener(function (string $reason, HeldConnection $connection): void {
            $handle = $connection->handle;
            $expiry = $this->streams[$handle]->expiry ?? null;
            unset($this->streams[$handle]);
            $this->limiter->forget($handle);
            $this->whisperLimiter->forget($handle);
            if ($expiry instanceof SubscriptionExpiry) {
                $expiry->schedule(null);
            }
        });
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
        $handle = $connection->handle;
        $rev = 0;
        if (count($topics) !== 1 || ! array_is_list($topics)) {
            $topics = array_values(array_unique($topics));
        }
        $coverage = static::mergeCoverage([], $grants, 0, $this->config->presenceMaxMemberBytes);
        $expiresAt = static::partition($topics, $coverage)[2];
        $coverage = $this->trimCoverage($coverage, $topics);

        $previous = $this->streams[$handle]->expiry ?? null;
        $expiry = $expiresAt === null ? $expire : new SubscriptionExpiry($this->loop, $expire);
        $this->streams[$handle] = new RegisteredSubscription($connection, $topics, $coverage, $rev, $expiry);

        if ($previous === null) {
            $connection->onClose($this->closeListener);
        } elseif ($previous instanceof SubscriptionExpiry) {
            $connection->onClose(static fn () => $previous->schedule(null));
        }

        if ($expiry instanceof SubscriptionExpiry) {
            $expiry->schedule($expiresAt);
        }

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
     * Check stream state and consume an admission token using monotonic seconds.
     */
    public function admit(string $handle, int $rev, float $now): ?ChangeResult
    {
        $rejection = $this->checkRevision($handle, $rev);
        if ($rejection !== null) {
            return $rejection;
        }

        $wait = $this->limiter->attempt($handle, $now);

        return $wait === null ? null : new ChangeResult(429, retryAfter: $wait);
    }

    /** Check attachment and charge the whisper against its stream. */
    public function admitWhisper(string $handle): ?ChangeResult
    {
        $rejection = $this->checkRevision($handle, null);
        if ($rejection !== null) {
            return $rejection;
        }

        $wait = $this->whisperLimiter->attempt($handle, hrtime(true) / 1e9);

        return $wait === null ? null : new ChangeResult(429, retryAfter: $wait);
    }

    /** Read current token coverage for a topic held by the stream. */
    public function whisperCoverage(string $handle, string $topic): ?array
    {
        $stream = $this->streams[$handle];
        $coverage = $stream->coverage[$topic] ?? null;

        return Topic::requiresToken($topic) && in_array($topic, $stream->topics, true)
            && $coverage !== null && $coverage['expiry'] > microtime(true) ? $coverage : null;
    }

    /**
     * Check that a revision still belongs to an attached, live stream.
     */
    protected function checkRevision(string $handle, ?int $rev): ?ChangeResult
    {
        $stream = $this->streams[$handle] ?? null;

        if ($stream === null) {
            return new ChangeResult(404, ['error' => 'connection_not_found']);
        }

        if (! $stream->connection->isAttached()) {
            return new ChangeResult(409, ['error' => 'not_attached']);
        }

        if ($rev !== null && $rev <= $stream->rev) {
            return new ChangeResult(409, ['error' => 'stale_revision', 'rev' => $stream->rev, 'topics' => $stream->topics]);
        }

        return null;
    }

    /**
     * Apply an authorized revision without yielding to the event loop.
     *
     * A heartbeat becomes a comment when the cursor already exceeds the hub
     * position. After reading the stream, the client's cursor is at least that position.
     *
     * @param  list<string>  $topics
     * @param  list<Grant>  $grants
     */
    public function apply(string $handle, int $rev, array $topics, array $grants, float $now): ChangeResult
    {
        $rejection = $this->checkRevision($handle, $rev);
        if ($rejection !== null) {
            return $rejection;
        }

        $stream = $this->streams[$handle];
        $connection = $stream->connection;
        $mismatched = [];
        $coverage = static::mergeCoverage($stream->coverage, $grants, $now, $this->config->presenceMaxMemberBytes, $stream->topics, $mismatched);
        $requested = array_values(array_unique($topics));
        $mismatched = array_intersect($requested, $mismatched);
        $coverage = array_diff_key($coverage, array_fill_keys($mismatched, true));
        [$topics, $denied, $expiresAt] = static::partition($requested, $coverage);

        if ($topics === [] && $mismatched === []) {
            return new ChangeResult(422, ['error' => 'invalid_token']);
        }

        $coverage = $this->trimCoverage($coverage, $topics);
        $expiresAt = SubscriptionExpiry::deadline($expiresAt, $now);
        $expiry = $stream->expiry;
        $deadline = $topics === [] ? 0 : $expiresAt;
        if ($deadline !== null && $expiry instanceof Closure) {
            $expiry = new SubscriptionExpiry($this->loop, $expiry);
        }

        $this->streams[$handle] = new RegisteredSubscription($connection, $topics, $coverage, $rev, $expiry);
        if ($expiry instanceof SubscriptionExpiry) {
            $expiry->schedule($deadline);
        }

        $position = $this->hub->position();
        if ($position !== null) {
            $connection->sendHeartbeat($position, Frame::heartbeat($position), Frame::comment());
            if ($connection->isClosed()) {
                return new ChangeResult(404, ['error' => 'connection_not_found']);
            }
        }

        $this->hub->attach($connection, $topics, array_column($coverage, 'member', 'topic'));
        if ($connection->isClosed()) {
            return new ChangeResult(404, ['error' => 'connection_not_found']);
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
     * @return array{list<string>, list<string>, ?int, array<string, ?Member>}
     */
    public static function coverage(array $topics, array $grants, int $maxMemberBytes = Member::DEFAULT_MAX_BYTES): array
    {
        $coverage = static::mergeCoverage([], $grants, 0, $maxMemberBytes);

        return [...static::partition($topics, $coverage), array_column($coverage, 'member', 'topic')];
    }

    /**
     * Retain the latest unexpired grant per topic.
     *
     * @param  array<string, array{topic: string, expiry: int, member: ?Member}>  $coverage
     * @param  list<Grant>  $grants
     * @return array<string, array{topic: string, expiry: int, member: ?Member}>
     */
    protected static function mergeCoverage(array $coverage, array $grants, float $now, int $maxMemberBytes, array $active = [], array &$mismatched = []): array
    {
        $incoming = [];
        $active = array_fill_keys($active, true);
        $previous = $coverage;
        $coverage = array_filter($coverage, fn (array $grant): bool => $grant['expiry'] > $now);

        foreach ($grants as $grant) {
            if ($grant->expiresAt <= $now) {
                continue;
            }

            foreach ($grant->topics as $topic) {
                $member = null;
                if (Topic::isPresence($topic)) {
                    if ($grant->member === null) {
                        continue;
                    }
                    try {
                        $grant->member->claim($maxMemberBytes);
                    } catch (\InvalidArgumentException) {
                        continue;
                    }
                    if (isset($incoming[$topic]) && $incoming[$topic] !== $grant->member->id) {
                        continue;
                    }
                    $first = ! isset($incoming[$topic]);
                    $incoming[$topic] = $grant->member->id;
                    $prior = $coverage[$topic]['member'] ?? null;
                    if (isset($active[$topic])) {
                        $prior ??= $previous[$topic]['member'] ?? null;
                    }
                    if (isset($active[$topic]) && $prior !== null && $prior->id !== $grant->member->id) {
                        $mismatched[] = $topic;

                        continue;
                    }
                    if (! isset($active[$topic]) && $first && $prior?->id !== $grant->member->id) {
                        unset($coverage[$topic]);
                        $prior = null;
                    }

                    $member = $prior ?? $grant->member;
                    if (! isset($active[$topic]) && $member->id !== $grant->member->id) {
                        continue;
                    }

                }

                $coverage[$topic] = ['topic' => $topic, 'expiry' => max($coverage[$topic]['expiry'] ?? 0, $grant->expiresAt), 'member' => $member];
            }
        }

        return $coverage;
    }

    /**
     * Preserve subscribed coverage and keep the longest-lived spare entries.
     *
     * @param  array<string, array{topic: string, expiry: int, member: ?Member}>  $coverage
     * @param  list<string>  $topics
     * @return array<string, array{topic: string, expiry: int, member: ?Member}>
     */
    protected function trimCoverage(array $coverage, array $topics): array
    {
        $cap = 2 * $this->config->maxTopicsPerConnection;
        if (count($coverage) <= $cap) {
            return $coverage;
        }

        $active = array_intersect_key($coverage, array_flip($topics));
        $spare = array_diff_key($coverage, $active);
        uasort($spare, fn (array $left, array $right): int => $right['expiry'] <=> $left['expiry']);

        return $active + array_slice($spare, 0, $cap - count($active), true);
    }

    /**
     * Partition requested topics by coverage and find the earliest deadline.
     *
     * @param  list<string>  $topics
     * @param  array<string, array{topic: string, expiry: int, member: ?Member}>  $coverage
     * @return array{list<string>, list<string>, ?int}
     */
    protected static function partition(array $topics, array $coverage): array
    {
        $accepted = [];
        $denied = [];
        $expiresAt = null;

        foreach ($topics as $topic) {
            if (Topic::requiresToken($topic)) {
                if (! isset($coverage[$topic])) {
                    $denied[] = $topic;

                    continue;
                }

                $expiresAt = min($expiresAt ?? $coverage[$topic]['expiry'], $coverage[$topic]['expiry']);
            }

            $accepted[] = $topic;
        }

        return [$accepted, $denied, $expiresAt];
    }
}
