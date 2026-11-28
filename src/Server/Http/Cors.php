<?php

namespace Arttecs\Murmur\Server\Http;

use Arttecs\Murmur\Server\ServerConfig;
use Psr\Http\Message\ResponseInterface;
use Psr\Http\Message\ServerRequestInterface;
use React\Http\Message\Response;

/**
 * Apply origin policy to subscription requests and their preflights.
 *
 * @internal
 */
class Cors
{
    /**
     * Return the CORS headers or false if the request origin is refused.
     *
     * @return array<string, string>|false
     */
    public static function headers(ServerRequestInterface $request, ServerConfig $config): array|false
    {
        if (in_array('*', $config->allowedOrigins, true)) {
            return ['Access-Control-Allow-Origin' => '*'];
        }

        if (! $request->hasHeader('Origin')) {
            return [];
        }

        $origin = $request->getHeaderLine('Origin');
        $normalized = Origin::normalize($origin);

        if ($normalized === null || ($normalized !== $config->publicOrigin && ! in_array($normalized, $config->allowedOrigins, true))) {
            return false;
        }

        return ['Access-Control-Allow-Origin' => $origin];
    }

    /**
     * Identify an origin refusal independently of authorization failures.
     */
    public static function refusal(): ResponseInterface
    {
        return new Response(403, ['Content-Type' => 'application/json'], '{"error":"origin_not_allowed"}');
    }

    /**
     * Advertise the supported methods and request headers.
     */
    public static function preflight(ServerRequestInterface $request, ServerConfig $config): ResponseInterface
    {
        $headers = static::headers($request, $config);

        if ($headers === false) {
            return static::refusal()->withHeader('Vary', 'Origin');
        }

        return new Response(204, $headers + [
            'Access-Control-Allow-Methods' => 'GET, POST',
            'Access-Control-Allow-Headers' => 'Authorization, Content-Type, Last-Event-ID',
            'Access-Control-Max-Age' => '600',
            'Vary' => 'Origin',
        ]);
    }
}
