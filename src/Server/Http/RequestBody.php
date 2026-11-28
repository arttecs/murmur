<?php

namespace Arttecs\Murmur\Server\Http;

use Psr\Http\Message\ServerRequestInterface;
use React\Promise\Deferred;
use React\Promise\PromiseInterface;
use React\Stream\ReadableStreamInterface;
use RuntimeException;
use Throwable;

use function React\Promise\resolve;

/**
 * Collect a request body within the configured byte limit.
 *
 * @internal
 */
class RequestBody
{
    /**
     * Read the body and propagate cancellation through asynchronous handling.
     *
     * @template T
     *
     * @param  callable(string|false|null): (T|PromiseInterface<T>)  $onBody
     * @return T|PromiseInterface<T>
     */
    public static function then(ServerRequestInterface $request, int $maxBytes, callable $onBody): mixed
    {
        $body = static::read($request, $maxBytes);

        if (! $body instanceof PromiseInterface) {
            return $onBody($body);
        }

        $cancelled = false;
        $inner = null;
        $outer = new Deferred(function (callable $resolve, callable $reject) use ($request, &$inner, &$cancelled): void {
            $cancelled = true;
            $request->getBody()->close();
            $inner?->cancel();
            $reject(new RuntimeException('Request body handling was cancelled.'));
        });

        $body->then(function (string|false|null $contents) use ($onBody, $outer, &$inner, &$cancelled): void {
            if ($cancelled) {
                return;
            }

            try {
                $inner = resolve($onBody($contents))->then($outer->resolve(...), $outer->reject(...));
            } catch (Throwable $error) {
                $outer->reject($error);
            }
        }, $outer->reject(...));

        return $outer->promise();
    }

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
            $contents = (string) $body;

            return strlen($contents) > $maxBytes ? false : $contents;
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
