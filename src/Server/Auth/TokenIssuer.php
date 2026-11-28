<?php

namespace Arttecs\Murmur\Server\Auth;

use Arttecs\Murmur\Server\Topic;
use Closure;
use Firebase\JWT\JWT;
use InvalidArgumentException;
use SensitiveParameter;

/**
 * Issue signed tokens for topic subscriptions.
 *
 * @internal
 */
class TokenIssuer
{
    /**
     * The clock that returns the current time in seconds.
     */
    protected Closure $clock;

    /**
     * Create a new subscription token issuer.
     *
     * @param  (callable(): int)|null  $clock
     *
     * @throws InvalidArgumentException
     */
    public function __construct(#[SensitiveParameter] protected string $secret, ?callable $clock = null, protected int $presenceMaxMemberBytes = Member::DEFAULT_MAX_BYTES)
    {
        Secret::assertValid($secret);

        $this->clock = Closure::fromCallable($clock ?? 'time');
    }

    /**
     * Issue a subscription token for the given topics and lifetime.
     *
     * @param  array<string>  $topics
     *
     * @throws InvalidArgumentException
     */
    public function issue(array $topics, int $ttlSeconds, ?array $member = null): string
    {
        if (array_filter($topics, fn (mixed $topic): bool => is_string($topic) && Topic::isValid($topic)) !== $topics) {
            throw new InvalidArgumentException('A subscription token must contain valid topic names.');
        }

        $now = ($this->clock)();

        $claims = [
            'topics' => array_values($topics),
            'exp' => $now + $ttlSeconds,
        ];
        if ($member !== null) {
            $claims['member'] = Member::fromClaim((object) $member, $this->presenceMaxMemberBytes)->claim($this->presenceMaxMemberBytes);
        }

        return JWT::encode($claims, $this->secret, 'HS256');
    }
}
