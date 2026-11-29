<?php

use Arttecs\Murmur\Broadcasting\MurmurBroadcaster;
use Arttecs\Murmur\Facades\Murmur;
use Arttecs\Murmur\MurmurManager;
use Arttecs\Murmur\MurmurServiceProvider;
use Orchestra\Testbench\Foundation\Application;

require __DIR__.'/../../vendor/autoload.php';

[, $url, $secret, $path, $except, $payload] = $argv;
$app = Application::create(options: ['extra' => ['providers' => [MurmurServiceProvider::class]]]);
$app['config']->set([
    'murmur.driver' => 'http',
    'murmur.publish_url' => $url,
    'murmur.secret' => $secret,
]);

$data = json_decode($payload, true, flags: JSON_THROW_ON_ERROR);
match ($path) {
    'single' => Murmur::publish('news', 'update', $data, $except),
    'batch' => Murmur::publishToTopics(['news', 'updates'], 'update', $data, $except),
    'stream' => Murmur::stream('news')->emit('update', $data),
    'broadcaster' => (new MurmurBroadcaster($app->make(MurmurManager::class)))
        ->broadcast(['news', 'updates'], 'update', $data + ['socket' => $except]),
};
