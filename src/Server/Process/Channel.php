<?php

namespace Arttecs\Murmur\Server\Process;

use React\EventLoop\LoopInterface;
use React\Stream\ReadableResourceStream;
use React\Stream\ReadableStreamInterface;
use React\Stream\WritableResourceStream;
use React\Stream\WritableStreamInterface;
use RuntimeException;

/**
 * Exchange JSON headers and optional raw payloads over two inherited pipes.
 *
 * @internal
 */
class Channel
{
    /** Descriptor read by the serving child. */
    public const INPUT = 3;

    /** Descriptor written by the serving child. */
    public const OUTPUT = 4;

    /** Default control frame limit, including the newline after a 64 KiB header. */
    protected const MAX_FRAME_BYTES = 65_537;

    /** Byte budget for queued writes on a supervised in-memory worker. */
    protected ?int $backlogLimit = null;

    /** Bytes submitted since the last drain. */
    protected int $bufferedBytes = 0;

    /** The incomplete frame carried over from the previous chunk. */
    protected string $buffer = '';

    /** Wrap the readable and writable ends of a channel. */
    public function __construct(
        protected ReadableStreamInterface $input,
        protected WritableStreamInterface $output,
        protected int $maxFrameBytes = self::MAX_FRAME_BYTES,
        protected ?int $maxWriteFrameBytes = null,
    ) {
        $output->on('drain', function (): void {
            $this->bufferedBytes = 0;
        });
    }

    /** Open and verify the channel inherited by the serving child. */
    public static function inherited(LoopInterface $loop, ?int $maxFrameBytes = null, ?int $maxWriteFrameBytes = null): self
    {
        $input = @fopen('php://fd/'.self::INPUT, 'rb');
        $output = @fopen('php://fd/'.self::OUTPUT, 'wb');

        if ($input === false || $output === false
            || ((fstat($input)['mode'] ?? 0) & 0170000) !== 0010000
            || ((fstat($output)['mode'] ?? 0) & 0170000) !== 0010000) {
            foreach ([$input, $output] as $stream) {
                if (is_resource($stream)) {
                    fclose($stream);
                }
            }

            throw new RuntimeException('The inherited Murmur server worker channel requires pipes on descriptors 3 and 4.');
        }

        return new self(
            new ReadableResourceStream($input, $loop),
            new WritableResourceStream($output, $loop, $maxFrameBytes === null ? null : 1),
            $maxFrameBytes ?? self::MAX_FRAME_BYTES,
            $maxWriteFrameBytes,
        );
    }

    /** Read a header and its declared number of raw payload bytes. */
    public function receive(callable $listener, ?callable $overflow = null): void
    {
        $header = null;
        $length = 0;
        $this->input->on('data', function (string $chunk) use ($listener, $overflow, &$header, &$length): void {
            $this->buffer .= $chunk;
            while (true) {
                if ($header === null) {
                    $newline = strpos($this->buffer, "\n");
                    if (($newline === false ? strlen($this->buffer) : $newline) >= $this->maxFrameBytes) {
                        break;
                    }
                    if ($newline === false) {
                        return;
                    }

                    $header = json_decode(substr($this->buffer, 0, $newline), true);
                    $this->buffer = substr($this->buffer, $newline + 1);
                    if (! is_array($header) || ! is_string($header['type'] ?? null)) {
                        break;
                    }

                    $length = array_key_exists('bytes', $header) ? $header['bytes'] : 0;
                    if (! is_int($length) || $length < 0 || $length > $this->maxFrameBytes - $newline - 1) {
                        break;
                    }
                }

                if (strlen($this->buffer) < $length) {
                    return;
                }

                $message = $header;
                if (array_key_exists('bytes', $header)) {
                    $message['data'] = substr($this->buffer, 0, $length);
                    $this->buffer = substr($this->buffer, $length);
                }
                $header = null;
                $listener($message);
                if (! $this->writable()) {
                    return;
                }
            }

            if ($overflow !== null) {
                $overflow();
            }
            $this->close();
        });
    }

    /** Register a callback for loss of the readable end. */
    public function onClose(callable $listener): void
    {
        $notified = false;
        $notify = function () use ($listener, &$notified): void {
            if (! $notified) {
                $notified = true;
                $listener();
            }
        };
        $this->input->on('close', $notify);
        $this->output->on('close', $notify);
    }

    /** Limit aggregate worker writes, allowing one legal frame to use the pipe on its own. */
    public function limitBacklog(int $bytes): void
    {
        $this->backlogLimit = $bytes;
    }

    /** Send a message if it fits and the outbound buffer has room. */
    public function send(array $message): bool
    {
        return $this->sendFrame(self::encode($message));
    }

    /** Submit a pre-encoded frame when the outbound buffer has room. */
    public function sendFrame(string $frame): bool
    {
        $length = strlen($frame);
        if (! $this->canSend($length)) {
            return false;
        }

        $this->write($frame);

        return true;
    }

    /** Check the frame and outbound backlog budgets without writing. */
    public function canSend(int $length): bool
    {
        return $this->writable() && $length <= ($this->maxWriteFrameBytes ?? $this->maxFrameBytes)
            && ($this->backlogLimit === null || $this->bufferedBytes + $length <= max($this->backlogLimit, $length));
    }

    /** Check that an ephemeral write leaves room for reliable traffic. */
    public function canSendWithReserve(int $payloadBytes, int $reserve): bool
    {
        return $this->backlogLimit === null || $this->bufferedBytes + $payloadBytes <= $this->backlogLimit - $reserve;
    }

    /** Encode a header followed by an optional opaque JSON payload. */
    public static function encode(array $message): string
    {
        $data = $message['data'] ?? null;
        if ($data !== null) {
            unset($message['data']);
            $message['bytes'] = strlen($data);
        }

        return json_encode($message, JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE)."\n".$data;
    }

    /** Check the wire length of a complete frame. */
    public function fits(string $frame): bool
    {
        return strlen($frame) <= ($this->maxWriteFrameBytes ?? $this->maxFrameBytes);
    }

    /** Write a checked frame and report whether the pipe can accept more. */
    public function write(string $frame): bool
    {
        if (! $this->fits($frame)) {
            return false;
        }

        $this->bufferedBytes += strlen($frame);

        $ready = $this->output->write($frame);
        if ($ready) {
            $this->bufferedBytes = 0;
        }

        return $ready;
    }

    /** Continue sending when the pipe drains its backpressure buffer. */
    public function onDrain(callable $listener): void
    {
        $this->output->on('drain', $listener);
    }

    /** Check whether the channel can send messages. */
    public function writable(): bool
    {
        return $this->input->isReadable() && $this->output->isWritable();
    }

    /** Close both channel streams. */
    public function close(): void
    {
        $this->input->close();
        $this->output->close();
    }
}
