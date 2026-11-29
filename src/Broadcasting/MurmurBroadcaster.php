<?php

namespace Arttecs\Murmur\Broadcasting;

use Arttecs\Murmur\Exceptions\PublishFailed;
use Arttecs\Murmur\MurmurManager;
use Arttecs\Murmur\Server\ConnectionId;
use Arttecs\Murmur\Server\Topic;
use Firebase\JWT\JWT;
use Illuminate\Broadcasting\Broadcasters\Broadcaster;
use Illuminate\Broadcasting\Channel;
use Illuminate\Http\Request;
use InvalidArgumentException;
use Symfony\Component\HttpKernel\Exception\AccessDeniedHttpException;

/**
 * Publish Laravel broadcasts and authorize private subscriptions through Murmur.
 *
 * @internal
 */
class MurmurBroadcaster extends Broadcaster
{
    /**
     * Create a broadcaster with the Murmur manager.
     */
    public function __construct(protected MurmurManager $manager) {}

    /**
     * Publish the given event to each channel.
     *
     * @param  array<Channel|string>  $channels
     * @param  string  $event
     * @param  array<string, mixed>  $payload
     *
     * @throws InvalidArgumentException
     * @throws PublishFailed
     */
    public function broadcast(array $channels, $event, array $payload = []): void
    {
        if (str_starts_with($event, 'murmur.')) {
            throw new InvalidArgumentException('Event names starting with "murmur." are reserved.');
        }

        $topics = $this->formatChannels($channels);

        $socket = $payload['socket'] ?? null;
        $except = is_string($socket) && ConnectionId::parseSocketId($socket) !== null ? $socket : null;
        unset($payload['socket']);

        if ($topics !== []) {
            $this->manager->publishToTopics(array_values(array_unique($topics)), $event, $payload, $except);
        }
    }

    /**
     * Authorize the private channel requested through Laravel's broadcasting endpoint.
     *
     * @param  Request  $request
     * @return array{token: string, expires_at: int}
     *
     * @throws AccessDeniedHttpException
     */
    public function auth($request): array
    {
        $topic = $request->channel_name;

        if (! is_string($topic) || ! Topic::isValid($topic) || ! Topic::requiresToken($topic) || in_array($topic, ['private-', 'presence-'], true)) {
            throw new AccessDeniedHttpException;
        }

        $channel = substr($topic, Topic::isPresence($topic) ? strlen('presence-') : strlen('private-'));

        if ($this->retrieveUser($request, $channel) === null) {
            throw new AccessDeniedHttpException;
        }

        return $this->verifyUserCanAccessChannel($request, $channel);
    }

    /**
     * Issue a token for the one private topic that passed the channel callback.
     *
     * @param  Request  $request
     * @return array{token: string, expires_at: int}
     */
    public function validAuthenticationResponse($request, $result): array
    {
        $topic = $request->channel_name;
        $member = null;
        if (Topic::isPresence($topic)) {
            $user = $this->retrieveUser($request, substr($topic, strlen('presence-')));
            $id = method_exists($user, 'getAuthIdentifierForBroadcasting')
                ? $user->getAuthIdentifierForBroadcasting()
                : $user->getAuthIdentifier();
            if (! is_string($id) && ! is_int($id)) {
                throw new AccessDeniedHttpException('Invalid presence member identifier.');
            }
            $member = ['id' => (string) $id];

            if (is_array($result)) {
                $member['info'] = $result;
            }
        }

        try {
            $token = $this->manager->token([$topic], member: $member);
        } catch (InvalidArgumentException $error) {
            if ($member === null) {
                throw $error;
            }

            throw new AccessDeniedHttpException($error->getMessage(), $error);
        }
        [, $encodedClaims] = explode('.', $token);
        $claims = JWT::jsonDecode(JWT::urlsafeB64Decode($encodedClaims));

        return ['token' => $token, 'expires_at' => $claims->exp];
    }
}
