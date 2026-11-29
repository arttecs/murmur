<?php

namespace Arttecs\Murmur\Server\Presence;

use Arttecs\Murmur\Server\Auth\Member;
use Arttecs\Murmur\Server\EventId;
use Closure;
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
local function fence(nodes, metadata, node, epoch)
    local known = redis.call('HGET', metadata, 'epoch')
    if known and tonumber(known) > tonumber(epoch) then
        return false
    end
    if known ~= epoch then
        redis.call('HSET', metadata, 'epoch', epoch)
    end
    redis.call('EXPIRE', metadata, 86400)
    local now = redis.call('TIME')
    redis.call('ZADD', nodes, 'NX', now[1] * 1000 + math.floor(now[2] / 1000), node)
    return true
end
LUA;

    /** Update entry indexes in O(1), then return the sorted member snapshot. */
    private const JOIN = <<<'LUA'
local stream, entries, members, counts, topics, nodes, metadata, localEntries = unpack(KEYS)
local topic, entry, id, member, cap, logSize, node, epoch = unpack(ARGV)
if not fence(nodes, metadata, node, epoch) then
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
    redis.call('HSET', localEntries, entry, id)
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
local localEntries = KEYS[8]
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
    redis.call('HDEL', localEntries, field)
end
LUA;

    /** Remove and unindex one entry in O(1). */
    private const LEAVE = <<<'LUA'
if not fence(KEYS[6], KEYS[7], node, ARGV[5]) then
    return redis.error_reply('ERR stale presence operation')
end
local id = redis.call('HGET', localEntries, entry)
if id then
    remove(entry, id)
end
if redis.call('HLEN', localEntries) == 0 then
    redis.call('SREM', topics, topic)
end
return 1
LUA;

    private const HEARTBEAT = <<<'LUA'
local now = redis.call('TIME')
redis.call('ZADD', KEYS[1], now[1] * 1000 + math.floor(now[2] / 1000), ARGV[1])
redis.call('HSETNX', KEYS[2], 'generation', now[1] .. string.format('%06d', tonumber(now[2])))
redis.call('EXPIRE', KEYS[2], 86400)
return redis.call('HGET', KEYS[2], 'generation')
LUA;

    private const CANDIDATES = <<<'LUA'
local now = redis.call('TIME')
return redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', '(' .. (now[1] * 1000 + math.floor(now[2] / 1000) - 15000), 'LIMIT', 0, 20)
LUA;

    /** Reap one node-topic in O(entries of that node in that topic). */
    private const REAP = <<<'LUA'
local nodes, metadata = KEYS[6], KEYS[7]
local now = redis.call('TIME')
local score = redis.call('ZSCORE', nodes, node)
if not score or tonumber(score) >= now[1] * 1000 + math.floor(now[2] / 1000) - 15000 then
    return 0
end
local fields = redis.call('HGETALL', localEntries)
for index = 1, #fields, 2 do
    remove(fields[index], fields[index + 1])
end
if #fields > 0 then
    redis.call('HSETNX', metadata, 'generation', now[1] .. string.format('%06d', tonumber(now[2])))
    redis.call('HINCRBY', metadata, 'generation', 1)
    redis.call('EXPIRE', metadata, 86400)
end
redis.call('SREM', topics, topic)
if redis.call('SCARD', topics) == 0 then
    redis.call('ZREM', nodes, node)
end
return 1
LUA;

    private ?Client $client = null;

    private Closure $connect;

    private LoopInterface $loop;

    private string $prefix;

    private int $epoch = 0;

    private bool $closed = false;

    public function __construct(
        string $url,
        private string $stream,
        private string $node,
        private int $logSize,
        private int $maxMembers,
        private int $maxMemberBytes = Member::DEFAULT_MAX_BYTES,
        ?LoopInterface $loop = null,
        private float $queryTimeout = 2.0,
        ?Closure $connect = null,
    ) {
        $this->prefix = RedisPresenceKeys::namespace($stream);
        $this->loop = $loop ?? Loop::get();
        $this->connect = $connect ?? fn (): Client => (new Factory($this->loop))->createLazyClient($url);
    }

    public function join(string $topic, string $entry, Member $member): PromiseInterface
    {
        return resolve(null)->then(fn () => $this->write(
            self::JOIN,
            $this->keys($topic, $this->node),
            [$topic, $entry, $member->id, json_encode($member->claim($this->maxMemberBytes), JSON_THROW_ON_ERROR), $this->maxMembers, $this->logSize, $this->node],
        ))->then(function (?array $result): PresenceSnapshot|PresenceFailure {
            if ($result === null) {
                return PresenceFailure::Full;
            }

            [$position, $members] = $result;

            return new PresenceSnapshot(array_map(
                fn (string $member) => Member::fromJson($member, PHP_INT_MAX),
                $members,
            ), $position === null ? null : EventId::tryParse($position));
        });
    }

    public function leave(string $topic, string $entry): PromiseInterface
    {
        return $this->write(
            self::REMOVE."\n".self::LEAVE,
            $this->keys($topic, $this->node),
            [$topic, $entry, $this->node, $this->logSize],
        )
            ->then(fn () => null);
    }

    public function heartbeat(): PromiseInterface
    {
        return $this->script(self::HEARTBEAT, [$this->prefix.'nodes', $this->prefix.'node:'.$this->node], [$this->node], min($this->queryTimeout, 4.0));
    }

    public function reap(): PromiseInterface
    {
        return $this->script(self::CANDIDATES, [$this->prefix.'nodes'])->then(function (array $dead): PromiseInterface {
            $remaining = 20;

            return $this->reapNodes($dead, $remaining)->then(fn () => $dead === [] ? false : $this->script(self::CANDIDATES, [$this->prefix.'nodes'])->then(fn (array $more): bool => $more !== []));
        });
    }

    public function close(): PromiseInterface
    {
        return resolve(null)->then(function (): void {
            $this->closed = true;
            $this->client?->close();
            $this->client = null;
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
                        $this->keys($topic, $node),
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
            $this->prefix.'nodes',
            $this->prefix.'node:'.$node,
            $this->prefix.'entries:'.$node.':'.$topic,
        ];
    }

    /**
     * Fence ambiguous writes before a retry can use a different Redis connection.
     */
    private function write(string $script, array $keys, array $args): PromiseInterface
    {
        $epoch = $this->epoch;

        return $this->script(self::FENCE."\n".$script, $keys, [...$args, $epoch])
            ->catch(function (Throwable $error) use ($epoch): never {
                $this->epoch = max($this->epoch, $epoch + 1);

                throw $error;
            });
    }

    private function script(string $script, array $keys, array $args = [], ?float $seconds = null): PromiseInterface
    {
        return $this->request('evalsha', [sha1($script), count($keys), ...$keys, ...$args], $seconds ?? $this->queryTimeout)
            ->catch(function (Throwable $error) use ($script, $keys, $args, $seconds): PromiseInterface {
                if (! str_contains($error->getMessage(), 'NOSCRIPT')) {
                    throw $error;
                }

                return $this->request('eval', [$script, count($keys), ...$keys, ...$args], $seconds ?? $this->queryTimeout);
            });
    }

    private function query(string $command, string|int ...$args): PromiseInterface
    {
        return $this->request($command, $args, $this->queryTimeout);
    }

    private function request(string $command, array $args, float $seconds): PromiseInterface
    {
        return resolve(null)->then(function () use ($command, $args, $seconds): PromiseInterface {
            if ($this->closed) {
                throw new \RuntimeException('The Redis presence store is closed.');
            }

            $client = $this->client ??= ($this->connect)();

            return timeout($client->{$command}(...$args), $seconds, $this->loop)
                ->catch(function (Throwable $error) use ($client): never {
                    if ($this->client === $client && ! str_contains($error->getMessage(), 'NOSCRIPT')) {
                        $this->client = null;
                        $client->close();
                    }

                    throw $error;
                });
        });
    }
}
