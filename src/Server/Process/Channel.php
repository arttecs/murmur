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
final class Channel
{
    public const INPUT = 3;

    public const OUTPUT = 4;

    private string $buffer = '';

    public function __construct(
        private ReadableStreamInterface $input,
        private WritableStreamInterface $output,
    ) {}

    public static function inherited(LoopInterface $loop): self
    {
        $input = @fopen('php://fd/'.self::INPUT, 'rb');
        $output = @fopen('php://fd/'.self::OUTPUT, 'wb');

        if ($input === false || $output === false) {
            throw new RuntimeException('Murmur could not open the inherited server worker channel.');
        }

        return new self(new ReadableResourceStream($input, $loop), new WritableResourceStream($output, $loop));
    }

    public function receive(callable $listener): void
    {
        $this->input->on('data', function (string $chunk) use ($listener): void {
            $lines = explode("\n", $this->buffer.$chunk);
            $this->buffer = array_pop($lines);

            foreach ($lines as $line) {
                $message = json_decode($line, true);
                if (is_array($message)) {
                    $listener($message);
                }
            }
        });
    }

    public function onClose(callable $listener): void
    {
        $this->input->on('close', $listener);
    }

    public function send(array $message): void
    {
        $this->output->write(json_encode($message, JSON_THROW_ON_ERROR)."\n");
    }

    public function close(): void
    {
        $this->input->close();
        $this->output->close();
    }
}
