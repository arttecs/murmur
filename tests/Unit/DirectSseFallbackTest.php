<?php

use Arttecs\Murmur\Server\Auth\JwtSubscriptionAuthorizer;
use Arttecs\Murmur\Server\Http\SseHandler;
use Arttecs\Murmur\Server\Hub;
use Arttecs\Murmur\Server\Log\MemoryEventLog;
use Arttecs\Murmur\Server\ServerConfig;
use React\EventLoop\StreamSelectLoop;
use React\Http\Message\ServerRequest;
use React\Socket\Connection as TcpConnection;
use React\Stream\ReadableStreamInterface;

use function React\Async\await;

it('keeps excluded connections on the React HTTP response path', function (string $kind) {
    $listener = stream_socket_server('tcp://127.0.0.1:0');
    $peer = stream_socket_client('tcp://'.stream_socket_get_name($listener, false));
    $resource = stream_socket_accept($listener);
    fclose($listener);
    $secret = str_repeat('x', 32);
    $loop = new StreamSelectLoop;
    $attempted = false;

    $socket = $kind === 'decorator'
        ? new class($resource, $loop) extends TcpConnection {}
    : new TcpConnection($resource, $loop);
    $socket->unix = $kind === 'unix';
    $socket->encryptionEnabled = $kind === 'encrypted';

    $handler = new SseHandler(
        new ServerConfig($secret),
        new MemoryEventLog,
        new Hub,
        $loop,
        new JwtSubscriptionAuthorizer($secret),
        static fn () => true,
        finishResponse: static function ($response) use (&$attempted) {
            $attempted = true;

            return $response;
        },
    );
    $protocol = $kind === 'version' ? '2.0' : '1.1';
    $request = (new ServerRequest('GET', '/sse', [], '', $protocol))->withQueryParams(['topics' => 'news']);

    try {
        $response = await($handler($request, $socket));
        expect($response->getStatusCode())->toBe(200)->and($attempted)->toBeTrue()
            ->and($response->getBody())->toBeInstanceOf(ReadableStreamInterface::class);
        $response->getBody()->close();
    } finally {
        $socket->close();
        fclose($peer);
    }
})->with(['unix', 'encrypted', 'decorator', 'version']);
