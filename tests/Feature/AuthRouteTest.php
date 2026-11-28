<?php

use Arttecs\Murmur\MurmurServiceProvider;
use Arttecs\Murmur\Server\Auth\TokenVerifier;
use Arttecs\Murmur\Tests\Fixtures\User;
use Illuminate\Support\Facades\Auth;
use Illuminate\Support\Facades\Broadcast;
use Illuminate\Support\Facades\Route;

beforeEach(function () {
    config([
        'app.key' => 'base64:'.base64_encode(str_repeat('a', 32)),
        'broadcasting.default' => 'murmur',
    ]);
    Broadcast::routes();
});

it('issues a token scoped to the channel requested through the laravel route', function () {
    Broadcast::channel('orders.{id}', fn (User $user, string $id): bool => $user->id === 9 && $id === '1');

    $response = $this->actingAs(new User(['id' => 9]))
        ->postJson('/broadcasting/auth', ['channel_name' => 'private-orders.1', 'socket_id' => 'any legacy socket'])
        ->assertOk()
        ->assertJsonStructure(['token', 'expires_at']);

    $grant = (new TokenVerifier(config('murmur.secret')))->verify($response->json('token'));
    expect($grant->topics)->toBe(['private-orders.1']);
    expect($response->json('expires_at'))->toBe($grant->expiresAt);
});

it('denies a private channel when the callback refuses it', function () {
    Broadcast::channel('orders.{id}', fn (): bool => false);

    $this->actingAs(new User(['id' => 9]))
        ->postJson('/broadcasting/auth', ['channel_name' => 'private-orders.1'])
        ->assertForbidden();
});

it('denies guests on private channels', function () {
    Broadcast::channel('orders.{id}', fn (): bool => true);

    $this->postJson('/broadcasting/auth', ['channel_name' => 'private-orders.1'])->assertForbidden();
});

it('denies public and malformed channel names before any callback runs', function (array $input) {
    foreach (['news', 'private-', 'private-orders 1', 'private-orders.1,private-admin', 'private-'.str_repeat('x', 200)] as $channel) {
        Broadcast::channel($channel, fn () => $this->fail('The channel callback ran.'));
    }

    $this->actingAs(new User(['id' => 9]))
        ->postJson('/broadcasting/auth', $input)
        ->assertForbidden();
})->with([
    'missing' => [[]],
    'array' => [['channel_name' => ['private-orders.1']]],
    'public' => [['channel_name' => 'news']],
    'empty channel' => [['channel_name' => 'private-']],
    'space' => [['channel_name' => 'private-orders 1']],
    'comma' => [['channel_name' => 'private-orders.1,private-admin']],
    'too long' => [['channel_name' => 'private-'.str_repeat('x', 200)]],
]);

it('issues a member token from the presence callback and broadcasting identity', function () {
    Broadcast::channel('rooms.1', fn (): array => ['name' => 'Ada']);
    $user = new class(['id' => 9]) extends User
    {
        public function getAuthIdentifierForBroadcasting(): string
        {
            return 'broadcast-9';
        }
    };

    $response = $this->actingAs($user)
        ->postJson('/broadcasting/auth', ['channel_name' => 'presence-rooms.1'])
        ->assertOk();

    $grant = (new TokenVerifier(config('murmur.secret')))->verify($response->json('token'));
    expect($grant->member->id)->toBe('broadcast-9')->and($grant->member->info->name)->toBe('Ada');
});

it('denies presence when the channel callback returns a falsy value', function () {
    Broadcast::channel('rooms.1', fn (): array => []);

    $this->actingAs(new User(['id' => 9]))
        ->postJson('/broadcasting/auth', ['channel_name' => 'presence-rooms.1'])
        ->assertForbidden();
});

it('uses the configured guard for each channel', function () {
    config([
        'auth.guards.partner' => ['driver' => 'murmur-partner'],
        'auth.guards.staff' => ['driver' => 'murmur-staff'],
    ]);
    Auth::viaRequest('murmur-partner', fn () => new User(['id' => 9]));
    Auth::viaRequest('murmur-staff', fn () => null);
    Broadcast::channel('orders.{id}', fn (User $user): bool => $user->id === 9, ['guards' => ['partner']]);
    Broadcast::channel('staff.{id}', fn (): bool => true, ['guards' => ['staff']]);

    $this->postJson('/broadcasting/auth', ['channel_name' => 'private-orders.1'])->assertOk();
    $this->actingAs(new User(['id' => 9]))
        ->postJson('/broadcasting/auth', ['channel_name' => 'private-staff.1'])
        ->assertForbidden();
});

it('registers no package authorization route even with legacy configuration', function () {
    config(['murmur.auth' => ['enabled' => true, 'path' => 'old/auth', 'middleware' => []]]);
    $provider = new MurmurServiceProvider($this->app);
    $provider->register();
    $provider->boot();

    expect(Route::has('murmur.auth'))->toBeFalse();
    $this->postJson('/murmur/auth')->assertNotFound();
    $this->postJson('/old/auth')->assertNotFound();
});

it('authorizes only well-formed UTF-8 private names within the byte limit', function (string $topic, bool $valid) {
    $topic = strlen($topic) >= 199 ? substr($topic, strlen('private-')) : $topic;

    Broadcast::channel($topic, fn (): bool => true);
    $response = $this->actingAs(new User(['id' => 9]))
        ->post('/broadcasting/auth', ['channel_name' => 'private-'.$topic])
        ->assertStatus($valid ? 200 : 403);

    if ($valid) {
        expect((new TokenVerifier(config('murmur.secret')))->verify($response->json('token'))->topics)
            ->toBe(['private-'.$topic]);
    }
})->with('wire topic boundaries');

it('handles presence callback information and validates broadcasting IDs', function (mixed $result, int|string $id, int $status, mixed $info) {
    Broadcast::channel('rooms.{id}', fn () => $result);
    $user = new class($id) extends User
    {
        public function __construct(private int|string $broadcastingId = 0)
        {
            parent::__construct(['id' => 9]);
        }

        public function getAuthIdentifierForBroadcasting(): int|string
        {
            return $this->broadcastingId;
        }
    };
    $response = $this->actingAs($user)->postJson('/broadcasting/auth', ['channel_name' => 'presence-rooms.1'])->assertStatus($status);
    if ($status === 200) {
        $member = (new TokenVerifier(config('murmur.secret')))->verify($response->json('token'))->member;
        expect($member->id)->toBe((string) $id)->and($member->info)->toBe($info);
    }
})->with([
    'boolean and numeric id' => [true, 42, 200, null],
    'object and string zero' => [(object) ['private' => true], '0', 200, null],
    'empty id' => [true, '', 403, null],
    'oversized info' => [['description' => str_repeat('x', 3000)], 'member', 403, null],
]);
