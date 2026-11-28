<?php

namespace Arttecs\Murmur\Server\Http;

use Psr\Http\Message\ServerRequestInterface;
use React\Promise\Deferred;
use React\Promise\PromiseInterface;
use React\Stream\ReadableStreamInterface;

/**
 * Collect a request body within the configured byte limit.
 *
 * @internal
 */
class RequestBody
{
    /**
     * Read the body, returning false on overflow or null if the stream closes early.
     *
     * @return string|false|null|PromiseInterface<string|false|null>
     */
    public static function read(ServerRequestInterface $request, int $maxBytes): string|false|null|PromiseInterface
    {
        $body = $request->getBody();

        if ($body->getSize() > $maxBytes) {
            return false;
        }

        if (! $body instanceof ReadableStreamInterface) {
            return (string) $body;
        }

        $result = new Deferred;
        $buffer = '';

        $body->on('data', function (string $chunk) use (&$buffer, $result, $maxBytes): void {
            if ($buffer === null) {
                return;
            }

            if (strlen($buffer) + strlen($chunk) > $maxBytes) {
                $buffer = null;
                $result->resolve(false);

                return;
            }

            $buffer .= $chunk;
        });

        $body->on('end', function () use (&$buffer, $result): void {
            $result->resolve($buffer);
        });

        $body->on('close', fn () => $result->resolve(null));

        return $result->promise();
    }
}
