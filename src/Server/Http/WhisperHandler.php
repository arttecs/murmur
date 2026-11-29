<?php

namespace Arttecs\Murmur\Server\Http;

use Arttecs\Murmur\Contracts\SubscriptionRelay;
use Arttecs\Murmur\Server\Auth\ControlCredential;
use Arttecs\Murmur\Server\Auth\Member;
use Arttecs\Murmur\Server\ChangeResult;
use Arttecs\Murmur\Server\ErrorReporter;
use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\Hub;
use Arttecs\Murmur\Server\Metrics;
use Arttecs\Murmur\Server\Process\WorkerProtocol;
use Arttecs\Murmur\Server\RateLimiter;
use Arttecs\Murmur\Server\Relay\ChannelSubscriptionRelay;
use Arttecs\Murmur\Server\Relay\RedisSubscriptionRelay;
use Arttecs\Murmur\Server\Relay\RelayEnvelope;
use Arttecs\Murmur\Server\Relay\WhisperFanout;
use Arttecs\Murmur\Server\ServerConfig;
use Arttecs\Murmur\Server\SubscriptionRegistry;
use Arttecs\Murmur\Server\Topic;
use Closure;
use Psr\Http\Message\ResponseInterface;
use Psr\Http\Message\ServerRequestInterface;
use React\EventLoop\LoopInterface;
use React\Http\Message\Response;
use React\Promise\PromiseInterface;
use React\Promise\Timer\TimeoutException;
use RuntimeException;
use stdClass;
use Throwable;

use function React\Promise\resolve;
use function React\Promise\Timer\timeout;

/**
 * Authorize ephemeral client events on the stream's owning node.
 *
 * @internal
 */
class WhisperHandler
{
    /** Share of the forwarder deadline available to the owning worker. */
    protected const FORWARDED_ADMISSION_FRACTION = 0.8;

    private RelayEnvelope $envelope;

    private string $key;

    private RateLimiter $budget;

    private RateLimiter $forwardStreams;

    private RateLimiter $forwardBudget;

    private int $pending = 0;

    private int|float|null $lastStaleReport = null;

    public function __construct(
        private ServerConfig $config,
        private SubscriptionRegistry $registry,
        private Hub $hub,
        private Closure $accepting,
        private Metrics $metrics,
        private LoopInterface $loop,
        private ?SubscriptionRelay $relay,
        private ?WhisperFanout $fanout,
    ) {
        $this->envelope = new RelayEnvelope($config->secret);
        $this->key = hash_hmac('sha256', 'murmur-whisper-v1', $config->secret, true);
        $this->budget = new RateLimiter($config->whisperSendsPerMinute, 1);
        $this->forwardStreams = new RateLimiter($config->whispersPerMinute);
        $this->forwardBudget = new RateLimiter($config->whisperSendsPerMinute, 1);
    }

    /** Authenticate and count the response at the HTTP entry point. */
    public function __invoke(ServerRequestInterface $request): ResponseInterface|PromiseInterface
    {
        $response = $this->handle($request);
        $count = function (ResponseInterface $response): ResponseInterface {
            $this->metrics->increment('murmur_whispers_total', labels: ['status' => (string) $response->getStatusCode()]);

            return $response;
        };

        return $response instanceof PromiseInterface ? $response->then($count) : $count($response);
    }

    /** Apply CORS and preserve the request body when forwarding. */
    private function handle(ServerRequestInterface $request): ResponseInterface|PromiseInterface
    {
        $headers = Cors::headers($request, $this->config);
        if ($headers === false) {
            return Cors::refusal();
        }
        $credential = ControlCredential::fromAuthorization($this->config->secret, $request->getHeaderLine('Authorization'));
        if ($credential === null) {
            return new Response(401, $headers + ['WWW-Authenticate' => 'Bearer']);
        }
        if (! ($this->accepting)()) {
            return new Response(503, $headers);
        }

        return RequestBody::then($request, $this->config->maxWhisperBytes, function (string|false|null $body) use ($credential, $headers): ResponseInterface|PromiseInterface {
            if ($body === false) {
                return new Response(413, $headers + ['Connection' => 'close']);
            }
            if ($body === null) {
                return new Response(400, $headers);
            }

            $result = $this->registry->owns($credential['node'])
                ? $this->accept($credential['handle'], $body)
                : $this->forward($credential['node'], $credential['handle'], $body);

            return $result instanceof PromiseInterface
                ? $result->then(fn (ChangeResult $result) => $result->response($headers))
                : $result->response($headers);
        });
    }

    /** Forward through the existing signed request and reply protocol. */
    private function forward(string $node, string $handle, string $body): ChangeResult|PromiseInterface
    {
        if (! ($this->accepting)()) {
            return new ChangeResult(503);
        }

        $now = hrtime(true) / 1e9;
        $retry = $this->forwardStreams->attempt($node.'.'.$handle, $now);
        if ($retry !== null) {
            return new ChangeResult(429, retryAfter: $retry);
        }
        if ($this->relay instanceof RedisSubscriptionRelay) {
            if (! $this->relay->whisperHealthy()) {
                return new ChangeResult(503);
            }
        } elseif ($this->relay === null || ! $this->relay->healthy()) {
            return $this->relay instanceof ChannelSubscriptionRelay ? new ChangeResult(503) : $this->notFound();
        }
        if ($this->pending >= 1000) {
            $this->drop('budget');

            return new ChangeResult(429, retryAfter: 1);
        }
        $deadline = $this->config->relayTimeoutSeconds;
        $payload = ['type' => 'whisper', 'handle' => $handle, 'body' => strtr(base64_encode($body), '+/', '-_')];
        if ($this->relay instanceof ChannelSubscriptionRelay) {
            $payload['admission_deadline'] = hrtime(true) + (int) ($deadline * self::FORWARDED_ADMISSION_FRACTION * 1e9);
        }
        $request = $this->envelope->request($this->registry->node, $node, $payload);
        if ($this->relay instanceof RedisSubscriptionRelay && ! $this->relay->fitsWhisperRequest($request, strlen($body))) {
            return new ChangeResult(413);
        }
        $retry = $this->forwardBudget->attempt('whisper', $now);
        if ($retry !== null) {
            $this->drop('budget');

            return new ChangeResult(429, retryAfter: $retry);
        }
        $this->pending++;
        $late = false;
        $mark = $this->loop->addTimer($deadline * 0.9, function () use (&$late): void {
            $late = true;
        });

        return timeout(resolve(null)->then(fn () => $this->relay->send($node, $request, $deadline)), $deadline + 0.01, $this->loop)
            ->then(function (?array $reply) use ($request, &$late): ChangeResult {
                $channelUnavailable = $this->relay instanceof ChannelSubscriptionRelay && $reply === ChannelSubscriptionRelay::WHISPER_UNAVAILABLE;
                if (($reply === null || $channelUnavailable) && $late) {
                    $this->metrics->increment('murmur_relay_timeouts_total');
                }
                if ($channelUnavailable || ($this->relay instanceof RedisSubscriptionRelay && $reply === RedisSubscriptionRelay::WHISPER_UNAVAILABLE)) {
                    return new ChangeResult(503);
                }
                $verified = $reply === null ? null : $this->envelope->verifyReply($request, $reply);

                return ($verified === null || ($verified['invalid_request'] ?? false) === true ? null : ChangeResult::fromArray($verified))
                    ?? $this->notFound();
            }, function (Throwable $error): ChangeResult {
                if ($error instanceof TimeoutException) {
                    $this->metrics->increment('murmur_relay_timeouts_total');
                }

                return $this->relay instanceof ChannelSubscriptionRelay ? new ChangeResult(503) : $this->notFound();
            })
            ->finally(function () use ($mark): void {
                $this->loop->cancelTimer($mark);
                $this->pending--;
            });
    }

    /** Report whether the fan-out transport returns an asynchronous admission result. */
    public function awaitsAdmission(): bool
    {
        return $this->fanout?->awaitsAdmission() ?? false;
    }

    /** Decode a bounded body from an authenticated relay request. */
    public function receive(array $payload): ChangeResult|PromiseInterface
    {
        $handle = $payload['handle'] ?? null;
        $encoded = $payload['body'] ?? null;
        if (! is_string($handle) || preg_match('/\A[0-9a-f]{32}\z/', $handle) !== 1
            || ! is_string($encoded)) {
            return new ChangeResult(400);
        }
        if (strlen($encoded) > 4 * ceil($this->config->maxWhisperBytes / 3)) {
            return new ChangeResult(413);
        }
        $body = base64_decode(strtr($encoded, '-_', '+/'), true);
        if ($body === false) {
            return new ChangeResult(400);
        }

        $deadline = $payload['admission_deadline'] ?? null;

        return strlen($body) > $this->config->maxWhisperBytes
            ? new ChangeResult(413) : $this->accept($handle, $body, is_int($deadline) ? $deadline : null);
    }

    /** Apply the current stream's authorization, rate, and fan-out limits. */
    protected function accept(string $handle, string $body, ?int $admissionDeadline = null): ChangeResult|PromiseInterface
    {
        if (! ($this->accepting)()) {
            return new ChangeResult(503);
        }
        $rejection = $this->registry->admitWhisper($handle);
        if ($rejection !== null) {
            return $rejection;
        }
        $input = json_decode($body);
        if (! $input instanceof stdClass || ! is_string($input->topic ?? null) || ! Topic::isValid($input->topic)
            || ! self::validEvent($input->event ?? null) || ! property_exists($input, 'data')) {
            return new ChangeResult(400);
        }
        $coverage = $this->registry->whisperCoverage($handle, $input->topic);
        if ($coverage === null) {
            return new ChangeResult(403, ['error' => 'forbidden_topic']);
        }
        if (($this->fanout !== null && ! $this->fanout->canPublish())
            || ($this->relay instanceof RedisSubscriptionRelay && ! $this->relay->whisperHealthy())) {
            return new ChangeResult(503);
        }
        $envelope = ['topic' => $input->topic, 'data' => $input->data, 'whisper' => true];
        if (Topic::isPresence($input->topic) && $coverage['member'] !== null) {
            $envelope['member'] = $coverage['member']->id;
        }
        $data = json_encode($envelope, JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE);
        if ($data === false) {
            return new ChangeResult(400);
        }
        $retry = $this->budget->attempt('whisper', hrtime(true) / 1e9);
        if ($retry !== null) {
            $this->drop('budget');

            return new ChangeResult(429, retryAfter: $retry);
        }

        if ($this->fanout === null) {
            $this->deliver($input->topic, $input->event, $handle, $data);
        } else {
            $message = json_encode([$input->topic, (int) floor(microtime(true) * 1000), $handle, $input->event, $data], JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE | JSON_THROW_ON_ERROR);
            try {
                $timeout = $this->config->relayTimeoutSeconds;
                if ($admissionDeadline !== null && $this->fanout->awaitsAdmission()) {
                    $now = hrtime(true);
                    if ($admissionDeadline <= $now) {
                        return new ChangeResult(503);
                    }
                    $timeout = min($timeout, ($admissionDeadline - $now) / 1e9);
                }
                $published = $this->fanout->broadcast($input->topic."\n".hash_hmac('sha256', $message, $this->key).'.'.$message, $timeout);
                if ($this->fanout->awaitsAdmission()) {
                    return $published->then(
                        static fn (int $accepted): ChangeResult => new ChangeResult($accepted > 0 ? 202 : 503),
                        function (Throwable $error): ChangeResult {
                            $this->publishFailed($error);

                            return new ChangeResult(503);
                        },
                    );
                }
                $published->then(function (int $subscribers): void {
                    if ($subscribers === 0) {
                        throw new RuntimeException('Redis whisper publish reached no subscribers.');
                    }
                })->catch($this->publishFailed(...));
            } catch (Throwable $error) {
                $this->publishFailed($error);

                return new ChangeResult(503);
            }
        }

        return new ChangeResult(202);
    }

    /** Skip unrelated topics before authenticating the fan-out message. */
    public function receiveFanout(string $wire): void
    {
        if (strlen($wire) > WorkerProtocol::whisperLimit($this->config->maxWhisperBytes, $this->config->presenceMaxMemberBytes)) {
            $this->drop('unauthenticated');

            return;
        }
        $prefixLength = strcspn($wire, "\n", 0, 201);
        if ($prefixLength === 0 || $prefixLength > 200 || ($wire[$prefixLength] ?? null) !== "\n") {
            $this->drop('unauthenticated');

            return;
        }
        $prefix = substr($wire, 0, $prefixLength);
        if (! $this->hub->hasSubscribers($prefix)) {
            return;
        }

        $wire = substr($wire, $prefixLength + 1);
        $message = substr($wire, 65);
        $payload = substr($wire, 64, 1) === '.' && hash_equals(hash_hmac('sha256', $message, $this->key), substr($wire, 0, 64))
            ? json_decode($message, true) : null;
        [$topic, $sentAt, $handle, $event, $data] = is_array($payload) && array_is_list($payload) && count($payload) === 5
            ? $payload : [null, null, null, null, null];
        if (! is_string($handle) || preg_match('/\A[0-9a-f]{32}\z/', $handle) !== 1 || ! self::validEvent($event)
            || $topic !== $prefix || ! Topic::isValid($topic) || ! Topic::requiresToken($topic)
            || ! is_int($sentAt) || ! is_string($data)) {
            $this->drop('unauthenticated');

            return;
        }
        $skew = microtime(true) * 1000 - $sentAt;
        if (abs($skew) > 60000) {
            $this->drop('stale');
            $now = hrtime(true);
            if ($this->lastStaleReport === null || $now - $this->lastStaleReport >= 60_000_000_000) {
                $this->lastStaleReport = $now;
                ErrorReporter::report(new RuntimeException(sprintf('Dropped stale whisper with observed clock skew of %+.0f ms.', $skew)), force: true);
            }

            return;
        }
        $envelope = json_decode($data);
        if (($envelope->topic ?? null) !== $topic || ($envelope->whisper ?? null) !== true || ! property_exists($envelope, 'data')
            || (property_exists($envelope, 'member') && (! Topic::isPresence($topic) || ! is_string($envelope->member) || ! Member::isValidId($envelope->member)))
            || strpbrk($data, "\r\n") !== false) {
            $this->drop('unauthenticated');

            return;
        }
        $this->deliver($topic, $event, $handle, $data);
    }

    /** Dispatch the already encoded payload without writing a cursor. */
    private function deliver(string $topic, string $event, string $handle, string $data): void
    {
        $this->hub->dispatchWhisper($topic, $handle, "event: {$event}\ndata: {$data}\n\n");
    }

    /** Check the wire event's prefix and SSE event name rules. */
    private static function validEvent(mixed $event): bool
    {
        return is_string($event) && $event !== 'client-' && str_starts_with($event, 'client-') && Event::isValidName($event);
    }

    /** Count a failed asynchronous publish and report it through the server. */
    private function publishFailed(Throwable $error): void
    {
        $this->drop('publish');
        ErrorReporter::report($error);
    }

    private function drop(string $reason): void
    {
        $this->metrics->increment('murmur_whispers_dropped_total', labels: ['reason' => $reason]);
    }

    private function notFound(): ChangeResult
    {
        return new ChangeResult(404, ['error' => 'connection_not_found']);
    }
}
