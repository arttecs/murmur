<?php

namespace Arttecs\Murmur\Server\Http;

use Evenement\EventEmitter;
use Psr\Http\Message\ResponseInterface;
use React\EventLoop\LoopInterface;
use React\Socket\Connection;
use React\Stream\WritableStreamInterface;
use RuntimeException;

/**
 * Write a close-delimited or chunked SSE response on an exclusively owned TCP write side.
 *
 * @internal
 */
final class DirectSseWriter extends EventEmitter implements WritableStreamInterface
{
    private string $pending = '';

    private bool $ending = false;

    private bool $notifyingEnd = false;

    private bool $deferWrite = false;

    private bool $closed = false;

    /** @var resource */
    private $resource;

    public function __construct(
        private Connection $socket,
        private LoopInterface $loop,
        private bool $chunked,
        private int $maxBufferBytes,
    ) {
        $this->resource = $socket->stream;
        $socket->on('close', $this->socketClosed(...));
    }

    /** Send the finalized headers before any SSE frames. */
    public function start(ResponseInterface $response): void
    {
        $version = $this->chunked ? '1.1' : '1.0';
        $response = $response->withHeader('Server', 'ReactPHP/1')->withHeader('Date', gmdate('D, d M Y H:i:s').' GMT');
        if ($this->chunked) {
            $response = $response->withHeader('Transfer-Encoding', 'chunked');
        }

        $head = "HTTP/{$version} 200 OK\r\n";
        foreach ($response->getHeaders() as $name => $values) {
            foreach ($values as $value) {
                $head .= "{$name}: {$value}\r\n";
            }
        }

        $this->queue($head."\r\n");
    }

    public function isWritable(): bool
    {
        return ! $this->closed && ! $this->ending && $this->socket->isWritable();
    }

    /** Return the exact wire bytes still waiting for the kernel. */
    public function bufferedBytes(): int
    {
        return strlen($this->pending);
    }

    public function write($data): bool
    {
        if (! $this->isWritable()) {
            return false;
        }

        if ($data !== '') {
            $this->queue($this->chunked ? dechex(strlen($data))."\r\n".$data."\r\n" : $data);
        }

        return $this->isWritable() && $this->bufferedBytes() <= $this->maxBufferBytes;
    }

    /** Match the HTTP stream's deferred final write before a shutdown deadline. */
    public function deferFinalWrite(): void
    {
        $this->deferWrite = true;
    }

    public function end($data = null): void
    {
        if (! $this->isWritable()) {
            return;
        }

        if ($data !== null) {
            $this->write($data);
        }

        if ($this->closed) {
            return;
        }

        $this->ending = true;
        if ($this->chunked) {
            $this->queue("0\r\n\r\n");
        }

        if ($this->closed) {
            return;
        }

        $this->notifyingEnd = true;
        try {
            $this->emit('close');
        } finally {
            $this->notifyingEnd = false;
            $this->removeAllListeners();
            if ($this->pending === '') {
                $this->socket->end();
            }
        }
    }

    public function close(): void
    {
        if ($this->notifyingEnd) {
            return;
        }

        $this->socketClosed();
        $this->socket->close();
    }

    /** Flush queued bytes and wake presence writers at their existing threshold. */
    private function flush(): void
    {
        if ($this->closed || $this->pending === '') {
            return;
        }

        $before = $this->bufferedBytes();
        $failed = false;
        set_error_handler(static function () use (&$failed): void {
            $failed = true;
        });
        try {
            $sent = fwrite($this->resource, $this->pending);
        } finally {
            restore_error_handler();
        }

        $sent = $this->checkWrite($sent, $failed);
        if ($sent === null) {
            return;
        }

        $this->pending = substr($this->pending, $sent);
        if ($this->pending === '') {
            $this->loop->removeWriteStream($this->resource);
            if ($this->ending) {
                $this->socket->end();

                return;
            }
        }

        if (! $this->ending && $before >= $this->maxBufferBytes / 2 && $this->bufferedBytes() < $this->maxBufferBytes / 2) {
            $this->emit('drain');
        }
    }

    private function queue(string $bytes): void
    {
        if ($this->pending !== '') {
            $this->pending .= $bytes;

            return;
        }

        $sent = $this->deferWrite ? 0 : $this->checkWrite(@fwrite($this->resource, $bytes));
        if ($sent !== null && $sent < strlen($bytes)) {
            $this->pending = substr($bytes, $sent);
            $this->loop->addWriteStream($this->resource, $this->flush(...));
        }
    }

    private function checkWrite(int|false $sent, bool $failed = false): ?int
    {
        if ($sent === false || ($sent === 0 && ($failed || feof($this->resource)))) {
            $this->emit('error', [new RuntimeException('Unable to write to the SSE socket.')]);
            $this->close();

            return null;
        }

        return $sent;
    }

    private function socketClosed(): void
    {
        if ($this->closed) {
            return;
        }

        $this->closed = true;
        if ($this->pending !== '') {
            $this->loop->removeWriteStream($this->resource);
            $this->pending = '';
        }

        $this->emit('close');
        $this->removeAllListeners();
    }
}
