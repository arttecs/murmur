<?php

namespace Arttecs\Murmur\Server\Http;

use Arttecs\Murmur\Server\Auth\Signature;
use Arttecs\Murmur\Server\ConnectionId;
use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\Log\MemoryEventLog;
use Arttecs\Murmur\Server\ServerConfig;
use Arttecs\Murmur\Server\Topic;
use Closure;
use Psr\Http\Message\ResponseInterface;
use Psr\Http\Message\ServerRequestInterface;
use React\Http\Message\Response;
use React\Promise\PromiseInterface;
use stdClass;

/**
 * Accept signed publish requests and append their events to the in-memory log.
 *
 * @internal
 */
class PublishHandler
{
    /** Minimum usable publish timeout hint in milliseconds. */
    protected const MIN_TIMEOUT_HINT_MS = 100;

    /**
     * Create a handler for the server's in-memory log.
     */
    public function __construct(protected ServerConfig $config, protected MemoryEventLog $log, protected ?Closure $forward = null) {}

    /**
     * Read the request body within the configured limit and validate its signature.
     *
     * @return ResponseInterface|PromiseInterface<ResponseInterface>
     */
    public function __invoke(ServerRequestInterface $request, ?Closure $awaitingAcknowledgement = null): ResponseInterface|PromiseInterface
    {
        $started = hrtime(true);
        $hint = $this->forward === null ? '' : $request->getHeaderLine('X-Murmur-Publish-Timeout');
        $timeoutMs = preg_match('/\A[0-9]+\z/', $hint) === 1 && (int) $hint >= self::MIN_TIMEOUT_HINT_MS && (int) $hint <= 5000 ? (int) $hint : null;
        $timestamp = $request->getHeaderLine('X-Murmur-Timestamp');
        $signature = $request->getHeaderLine('X-Murmur-Signature');

        if (preg_match('/\A[0-9]+\z/', $timestamp) !== 1 || $signature === '') {
            return new Response(401, ['Connection' => 'close']);
        }

        return RequestBody::then($request, $this->config->maxPayloadBytes, function (string|false|null $body) use ($timestamp, $signature, $awaitingAcknowledgement, $timeoutMs, $started): ResponseInterface|PromiseInterface {
            return match ($body) {
                null => new Response(422, ['Connection' => 'close']),
                false => new Response(413, ['Connection' => 'close']),
                default => $this->publish($body, (int) $timestamp, $signature, $awaitingAcknowledgement, $timeoutMs, $started),
            };
        });
    }

    /**
     * Verify the raw body and append events after validating the entire payload.
     */
    protected function publish(string $body, int $timestamp, string $signature, ?Closure $awaitingAcknowledgement, ?int $timeoutMs, int $started): ResponseInterface|PromiseInterface
    {
        if (! Signature::verify($this->config->secret, $timestamp, $body, $signature, time(), $this->config->signatureToleranceSeconds)) {
            return new Response(401);
        }

        $payload = json_decode($body);

        if (! $payload instanceof stdClass
            || property_exists($payload, 'topic') === property_exists($payload, 'topics')
            || ! is_string($payload->event ?? null) || ! Event::isPublishableName($payload->event)
            || (property_exists($payload, 'except') && (! is_string($payload->except) || ConnectionId::parseSocketId($payload->except) === null))) {
            return $this->invalid();
        }

        $data = $payload->data ?? null;

        if (json_encode($data) === false) {
            return $this->invalid();
        }

        $batch = property_exists($payload, 'topics');
        $topics = $batch ? $payload->topics : [$payload->topic];

        if (! is_array($topics) || $topics === [] || count($topics) > $this->config->maxTopicsPerPublish) {
            return $this->invalid();
        }

        $events = [];

        foreach ($topics as $topic) {
            if (! is_string($topic) || ! Topic::isValid($topic) || isset($events[$topic])) {
                return $this->invalid();
            }

            $events[$topic] = new Event($topic, $payload->event, $data, except: $payload->except ?? null);
        }

        if ($this->forward !== null) {
            $awaitingAcknowledgement?->__invoke();

            return ($this->forward)($events, $timeoutMs, $started)->then(fn (array|int|null $result): ResponseInterface => is_array($result)
                ? $this->accepted($batch, $result)
                : new Response($result ?? 503));
        }

        $ids = [];

        foreach ($events as $event) {
            $ids[] = (string) $this->log->append($event)->id;
        }

        return $this->accepted($batch, $ids);
    }

    /** Return the IDs assigned to the completed publish. */
    protected function accepted(bool $batch, array $ids): ResponseInterface
    {
        return new Response(202, ['Content-Type' => 'application/json'], json_encode(
            $batch ? ['ids' => $ids] : ['id' => $ids[0]],
            JSON_THROW_ON_ERROR,
        ));
    }

    /**
     * Reject a payload and advertise multi-topic support and its limit.
     *
     * The header lets a publisher tell this rejection from an older server that
     * does not understand the topics field.
     */
    protected function invalid(): ResponseInterface
    {
        return new Response(422, ['X-Murmur-Publish-Topics' => (string) $this->config->maxTopicsPerPublish]);
    }
}
