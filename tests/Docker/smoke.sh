set -eu

image=murmur-smoke
secret=smoke-secret-with-at-least-32-bytes
container=
failing=
supervised=

cleanup() {
    for id in $container $failing $supervised; do
        docker rm -f "$id" > /dev/null 2>&1 || true
    done
}

fail() {
    echo "smoke: $1" >&2
    for id in $container $failing $supervised; do
        docker logs "$id" >&2 || true
    done
    exit 1
}

recorded_at() {
    docker exec "$container" php tests/Support/metrics-artisan.php murmur:status --json 2> /dev/null \
        | sed -n 's/.*"recorded_at":\([0-9]*\).*/\1/p' | head -n 1
}

writer_pid() {
    docker exec "$container" pgrep -f 'murmur:worker' | tr '\n' ' '
}

trap cleanup EXIT

docker build --quiet --file tests/Docker/Dockerfile --tag "$image" . > /dev/null

container=$(docker run --detach \
    --env MURMUR_SECRET="$secret" \
    --env MURMUR_METRICS_STORE=cache \
    --env MURMUR_METRICS_CACHE_STORE=file \
    --env MURMUR_METRICS_INTERVAL=1 \
    --env MURMUR_METRICS_TTL=30 \
    --env MURMUR_LIFECYCLE_EVENTS=true \
    --env MURMUR_TEST_LIFECYCLE_FILE=/tmp/murmur-lifecycle.jsonl \
    "$image" php tests/Support/metrics-artisan.php murmur:serve)

docker exec "$container" sh -c "tr '\\0' ' ' < /proc/1/cmdline" | grep -q 'murmur:serve' \
    || fail 'the server is not the init process of the container'
docker exec "$container" sh -c 'command -v bash' > /dev/null 2>&1 \
    && fail 'the image has bash, so it does not prove the recorder works without it'

first=
attempts=0
while [ -z "$first" ]; do
    attempts=$((attempts + 1))
    [ "$attempts" -le 30 ] || fail 'no snapshot was stored'
    sleep 1
    first=$(recorded_at)
done
pid=$(writer_pid)

docker exec "$container" php -r '
    $stream = fopen("http://127.0.0.1:8080/sse?topics=smoke", "r", false, stream_context_create(["http" => ["timeout" => 5]]));
    if ($stream === false) {
        exit(1);
    }
    while (($line = fgets($stream)) !== false && trim($line) !== "event: murmur.attached") {
    }
    fclose($stream);
    exit($line === false ? 1 : 0);
' || fail 'the SSE subscription did not attach'

attempts=0
until docker exec "$container" grep -q '"phase":"opened"' /tmp/murmur-lifecycle.jsonl 2> /dev/null &&
    docker exec "$container" grep -q '"phase":"closed"' /tmp/murmur-lifecycle.jsonl 2> /dev/null; do
    attempts=$((attempts + 1))
    [ "$attempts" -le 30 ] || fail 'lifecycle events did not reach the listener'
    sleep 1
done

later=$first
attempts=0
while [ "$later" -lt $((first + 3)) ]; do
    attempts=$((attempts + 1))
    [ "$attempts" -le 30 ] || fail 'snapshots stopped being stored'
    sleep 1
    later=$(recorded_at)
done

[ "$(writer_pid)" = "$pid" ] || fail 'the writer was replaced'
[ "$(echo "$pid" | wc -w)" -eq 1 ] || fail 'expected exactly one writer'

docker stop --time 10 "$container" > /dev/null
[ "$(docker inspect --format '{{.State.ExitCode}}' "$container")" -eq 0 ] || fail 'the server did not exit cleanly'
docker logs "$container" 2>&1 | grep -q 'recording has stopped' && fail 'the writer exited while serving'
docker logs "$container" 2>&1 | grep -Ei 'TypeError|Fatal error|Uncaught' && fail 'the server logged a PHP crash'

failing=$(docker run --detach \
    --env MURMUR_SECRET="$secret" \
    --env MURMUR_METRICS_STORE=database \
    --env MURMUR_METRICS_INTERVAL=1 \
    --env DB_CONNECTION=sqlite \
    --env DB_DATABASE=:memory: \
    --env LOG_CHANNEL=stderr \
    "$image")

attempts=0
until docker logs "$failing" 2>&1 | grep -q 'murmur_metrics'; do
    attempts=$((attempts + 1))
    [ "$attempts" -le 30 ] || fail 'the cause of a failed write did not reach the container log'
    sleep 1
done

docker stop --time 10 "$failing" > /dev/null
[ "$(docker inspect --format '{{.State.ExitCode}}' "$failing")" -eq 0 ] || fail 'the server with a failing store did not exit cleanly'
docker logs "$failing" 2>&1 | grep -Ei 'TypeError|Fatal error|Uncaught' && fail 'the server with a failing store logged a PHP crash'

supervised=$(docker run --detach \
    --env MURMUR_SECRET="$secret" \
    --env MURMUR_DRIVER=process-test \
    --env MURMUR_LIVE_SUBSCRIPTIONS=false \
    --env MURMUR_METRICS_STORE=fake \
    --env MURMUR_METRICS_INTERVAL=1 \
    --env MURMUR_TEST_WORKERS=/tmp \
    --env MURMUR_TEST_METRICS_FILE=/tmp/metrics.jsonl \
    "$image" php tests/Support/serve-workers-artisan.php murmur:serve --workers=2)

docker exec "$supervised" sh -c "tr '\0' ' ' < /proc/1/cmdline" | grep -q -- '--workers=2' \
    || fail 'the supervisor is not PID 1'

attempts=0
until docker logs "$supervised" 2>&1 | grep -q '(2 workers)' &&
    [ "$(docker exec "$supervised" pgrep -f 'murmur:worker' | wc -l)" -eq 2 ]; do
    attempts=$((attempts + 1))
    [ "$attempts" -le 30 ] || fail 'two supervised workers did not start'
    sleep 1
done

victim=$(docker exec "$supervised" cat /tmp/index-1)
writer=$(docker exec "$supervised" cat "/proc/$victim/task/$victim/children" | tr -d ' ')
[ -n "$writer" ] || fail 'worker 1 has no metrics writer'
docker exec "$supervised" kill -KILL "$victim"

attempts=0
until docker logs "$supervised" 2>&1 | grep -q 'worker 1 stopped (signal 9)' &&
    docker exec "$supervised" test ! -e "/proc/$writer" &&
    [ "$(docker exec "$supervised" pgrep -f 'murmur:worker' | wc -l)" -eq 2 ]; do
    attempts=$((attempts + 1))
    [ "$attempts" -le 30 ] || fail 'PID 1 did not reap the old writer and replace the worker'
    sleep 1
done

docker stop --time 10 "$supervised" > /dev/null
[ "$(docker inspect --format '{{.State.ExitCode}}' "$supervised")" -eq 0 ] || fail 'the supervisor did not exit cleanly'

echo 'smoke: ok'
