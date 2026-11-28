<?php

namespace Arttecs\Murmur\Server\Process;

use React\EventLoop\LoopInterface;
use React\Stream\ReadableResourceStream;
use React\Stream\ReadableStreamInterface;
use React\Stream\WritableResourceStream;
use React\Stream\WritableStreamInterface;
use RuntimeException;

/**
 * Exchange newline-delimited JSON messages over two inherited pipes.
 *
 * @internal
 */
class Channel
{
    /** Descriptor read by the serving child. */
    public const INPUT = 3;

    /** Descriptor written by the serving child. */
    public const OUTPUT = 4;

    /** Maximum length of a single wire message in bytes. */
    protected const MAX_LINE_BYTES = 65_536;

    /** The incomplete line carried over from the previous chunk. */
    protected string $buffer = '';

    /** Wrap the readable and writable ends of a channel. */
    public function __construct(
        protected ReadableStreamInterface $input,
        protected WritableStreamInterface $output,
        protected int $maxLineBytes = self::MAX_LINE_BYTES,
    ) {}

    /** Open and verify the channel inherited by the serving child. */
    public static function inherited(LoopInterface $loop, int $maxLineBytes = self::MAX_LINE_BYTES): self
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

        return new self(new ReadableResourceStream($input, $loop), new WritableResourceStream($output, $loop), $maxLineBytes);
    }

    /** Decode complete messages and close the channel on an oversized line. */
    public function receive(callable $listener, ?callable $overflow = null): void
    {
        $this->input->on('data', function (string $chunk) use ($listener, $overflow): void {
            $lines = explode("\n", $chunk);
            $tail = array_pop($lines);

            foreach ($lines as $line) {
                if (strlen($this->buffer) + strlen($line) > $this->maxLineBytes) {
                    if ($overflow !== null) {
                        $overflow();
                    }
                    $this->close();

                    return;
                }

                $message = json_decode($this->buffer.$line, true);
                $this->buffer = '';
                if (is_array($message)) {
                    $listener($message);
                }
            }

            if (strlen($this->buffer) + strlen($tail) > $this->maxLineBytes) {
                if ($overflow !== null) {
                    $overflow();
                }
                $this->close();

                return;
            }

            $this->buffer .= $tail;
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

    /** Write one JSON message to the channel. */
    public function send(array $message): void
    {
        $this->write(self::encode($message));
    }

    /** Encode a complete frame for reuse across channels. */
    public static function encode(array $message): string
    {
        return json_encode($message, JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE)."\n";
    }

    /** Write a frame and report whether the pipe can accept more. */
    public function write(string $frame): bool
    {
        return $this->output->write($frame);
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
