<?php

namespace Arttecs\Murmur\Server\Presence;

use Arttecs\Murmur\Server\Auth\Member;
use Arttecs\Murmur\Server\EventId;
use Clue\React\Redis\Client;
use Clue\React\Redis\Factory;
use React\EventLoop\Loop;
use React\EventLoop\LoopInterface;
use React\Promise\PromiseInterface;
use Throwable;

use function React\Promise\resolve;
use function React\Promise\Timer\timeout;

/**
 * Store membership and its stream transitions atomically in Redis.
 *
 * @internal
 */
class RedisPresenceStore implements PresenceStore
{
    private const FENCE = <<<'LUA'
local function fence(nodes, recovering, epochs, node, epoch)
    local known = redis.call('HGET', epochs, node)
    if known and tonumber(known) > tonumber(epoch) then
        return false
    end
    if known ~= epoch then
        redis.call('HSET', epochs, node, epoch)
    end
    local now = redis.call('TIME')
    if redis.call('ZADD', nodes, 'NX', now[1] * 1000 + math.floor(now[2] / 1000), node) == 1 then
        redis.call('SADD', recovering, node)
    end
    return true
end
LUA;

    private const JOIN = <<<'LUA'
local stream, entries, members, counts, topics, nodes, recovering, epochs = unpack(KEYS)
local topic, entry, id, member, cap, logSize, node, epoch = unpack(ARGV)
if not fence(nodes, recovering, epochs, node, epoch) then
    return redis.error_reply('ERR stale presence operation')
end
if not redis.call('HGET', entries, entry) then
    local count = redis.call('HGET', counts, id)
    if not count then
        if redis.call('HLEN', members) >= tonumber(cap) then
            return false
        end
        redis.call('XADD', stream, 'MAXLEN', '~', logSize, '*', 'topic', topic, 'name', 'murmur.presence.joined', 'data', member)
        redis.call('HSET', members, id, member)
    end
    redis.call('HINCRBY', counts, id, 1)
    redis.call('HSET', entries, entry, id)
    redis.call('SADD', topics, topic)
end
local tail = redis.call('XREVRANGE', stream, '+', '-', 'COUNT', 1)
local snapshot = redis.call('HVALS', members)
table.sort(snapshot)
local position = false
if #tail ~= 0 then
    position = tail[1][1]
end
return {position, snapshot}
LUA;

    private const REMOVE = <<<'LUA'
local stream, entries, members, counts, topics = unpack(KEYS)
local topic, entry, node, logSize = unpack(ARGV)
local prefix = node .. '.'
local function remove(field, id)
    local count = tonumber(redis.call('HGET', counts, id))
    if count == 1 then
        local last = cjson.encode({id = id})
        redis.call('XADD', stream, 'MAXLEN', '~', logSize, '*', 'topic', topic, 'name', 'murmur.presence.left', 'data', last)
        redis.call('HDEL', counts, id)
        redis.call('HDEL', members, id)
    else
        redis.call('HINCRBY', counts, id, -1)
    end
    redis.call('HDEL', entries, field)
end
LUA;

    private const LEAVE = <<<'LUA'
if not fence(KEYS[6], KEYS[7], KEYS[8], node, ARGV[5]) then
    return redis.error_reply('ERR stale presence operation')
end
local id = redis.call('HGET', entries, entry)
if id then
    remove(entry, id)
end
for _, field in ipairs(redis.call('HKEYS', entries)) do
    if string.sub(field, 1, #prefix) == prefix then
        return 1
    end
end
redis.call('SREM', topics, topic)
return 1
LUA;

    private const HEARTBEAT = <<<'LUA'
local now = redis.call('TIME')
local isNew = redis.call('ZADD', KEYS[1], now[1] * 1000 + math.floor(now[2] / 1000), ARGV[1])
local interruptedReap = redis.call('SREM', KEYS[2], ARGV[1])
return isNew == 0 and interruptedReap == 0 and 1 or 0
LUA;

    private const CANDIDATES = <<<'LUA'
local now = redis.call('TIME')
return redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', '(' .. (now[1] * 1000 + math.floor(now[2] / 1000) - 15000), 'LIMIT', 0, 20)
LUA;

    private const REAP = <<<'LUA'
local nodes, recovering = KEYS[6], KEYS[7]
local now = redis.call('TIME')
local score = redis.call('ZSCORE', nodes, node)
if not score or tonumber(score) >= now[1] * 1000 + math.floor(now[2] / 1000) - 15000 then
    return 0
end
local fields = redis.call('HGETALL', entries)
for index = 1, #fields, 2 do
    if string.sub(fields[index], 1, #prefix) == prefix then
        remove(fields[index], fields[index + 1])
    end
end
redis.call('SREM', topics, topic)
if redis.call('SCARD', topics) == 0 then
    redis.call('ZREM', nodes, node)
    redis.call('SREM', recovering, node)
    redis.call('HDEL', KEYS[8], node)
else
    redis.call('SADD', recovering, node)
end
return 1
LUA;

    private Client $client;

    private LoopInterface $loop;

    private string $prefix;

    private int $epoch = 0;

    public function __construct(
        string $url,
        private string $stream,
        private string $node,
        private int $logSize,
        private int $maxMembers,
        private int $maxMemberBytes = Member::DEFAULT_MAX_BYTES,
        ?LoopInterface $loop = null,
    ) {
        $this->prefix = RedisPresenceKeys::namespace($stream);
        $this->loop = $loop ?? Loop::get();
        $this->client = (new Factory($this->loop))->createLazyClient($url);
    }

    public function join(string $topic, string $entry, Member $member): PromiseInterface
    {
        return resolve(null)->then(fn () => $this->write(
            self::JOIN,
            [...$this->keys($topic, $this->node), $this->prefix.'nodes', $this->prefix.'recovering'],
            [$topic, $entry, $member->id, json_encode($member->claim($this->maxMemberBytes), JSON_THROW_ON_ERROR), $this->maxMembers, $this->logSize, $this->node],
        ))->then(function (?array $result): PresenceSnapshot|PresenceFailure {
            if ($result === null) {
                return PresenceFailure::Full;
            }

            [$position, $members] = $result;

            return new PresenceSnapshot(array_map(
                fn (string $member) => Member::fromClaim(json_decode($member, flags: JSON_THROW_ON_ERROR), $this->maxMemberBytes),
                $members,
            ), $position === null ? null : EventId::tryParse($position));
        });
    }

    public function leave(string $topic, string $entry): PromiseInterface
    {
        return $this->write(
            self::REMOVE."\n".self::LEAVE,
            [...$this->keys($topic, $this->node), $this->prefix.'nodes', $this->prefix.'recovering'],
            [$topic, $entry, $this->node, $this->logSize],
        )
            ->then(fn () => null);
    }

    public function heartbeat(): PromiseInterface
    {
        return $this->script(self::HEARTBEAT, [$this->prefix.'nodes', $this->prefix.'recovering'], [$this->node])->then(fn (int $known): bool => $known === 1);
    }

    public function reap(): PromiseInterface
    {
        return $this->script(self::CANDIDATES, [$this->prefix.'nodes'])->then(function (array $dead): PromiseInterface {
            $remaining = 20;

            return $this->reapNodes($dead, $remaining);
        });
    }

    public function close(): PromiseInterface
    {
        return resolve(null)->then(function (): void {
            $this->client->close();
        });
    }

    private function reapNodes(array $nodes, int $remaining): PromiseInterface
    {
        if ($nodes === [] || $remaining <= 0) {
            return resolve(null);
        }

        $node = array_shift($nodes);

        return $this->query('srandmember', $this->prefix.'n:'.$node, $remaining)
            ->then(function (array $topics) use ($nodes, $node, $remaining): PromiseInterface {
                $topics = $topics === [] ? [''] : $topics;
                $pending = resolve(null);
                foreach ($topics as $topic) {
                    $pending = $pending->then(fn () => $this->script(self::REMOVE."\n".self::REAP,
                        [...$this->keys($topic, $node), $this->prefix.'nodes', $this->prefix.'recovering', $this->prefix.'epochs'],
                        [$topic, '', $node, $this->logSize],
                    ));
                }

                return $pending->then(fn () => $this->reapNodes($nodes, $remaining - count($topics)));
            });
    }

    private function keys(string $topic, string $node): array
    {
        return [
            $this->stream,
            $this->prefix.'t:'.$topic,
            $this->prefix.'m:'.$topic,
            $this->prefix.'c:'.$topic,
            $this->prefix.'n:'.$node,
        ];
    }

    /**
     * Fence ambiguous writes before a retry can use a different Redis connection.
     */
    private function write(string $script, array $keys, array $args): PromiseInterface
    {
        $epoch = $this->epoch;

        return $this->script(self::FENCE."\n".$script, [...$keys, $this->prefix.'epochs'], [...$args, $epoch])
            ->catch(function (Throwable $error) use ($epoch): never {
                $this->epoch = max($this->epoch, $epoch + 1);

                throw $error;
            });
    }

    private function script(string $script, array $keys, array $args = []): PromiseInterface
    {
        return $this->query('evalsha', sha1($script), count($keys), ...$keys, ...$args)
            ->catch(function (Throwable $error) use ($script, $keys, $args): PromiseInterface {
                if (! str_contains($error->getMessage(), 'NOSCRIPT')) {
                    throw $error;
                }

                return $this->query('eval', $script, count($keys), ...$keys, ...$args);
            });
    }

    private function query(string $command, string|int ...$args): PromiseInterface
    {
        return resolve(null)->then(fn () => timeout($this->client->{$command}(...$args), 2, $this->loop));
    }
}
