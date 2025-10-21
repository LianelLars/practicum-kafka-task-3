@echo off
setlocal

echo == Tear down existing containers ==
docker compose down -v

echo == Start up containers ==
docker compose up -d --build

echo == Sleep 30s to let services start ==
timeout /t 30 /nobreak >NUL

echo == (Re)start faust-worker AFTER Kafka is up ==
docker compose up -d faust-worker

echo == Short pause for faust-worker to attach ==
timeout /t 5 /nobreak >NUL

echo == Ensure topics exist ==
docker compose exec -T kafka bash -lc "kafka-topics --bootstrap-server kafka:9092 --create --if-not-exists --topic messages --partitions 3 --replication-factor 1"
docker compose exec -T kafka bash -lc "kafka-topics --bootstrap-server kafka:9092 --create --if-not-exists --topic filtered_messages --partitions 3 --replication-factor 1"
docker compose exec -T kafka bash -lc "kafka-topics --bootstrap-server kafka:9092 --create --if-not-exists --topic blocked_users --partitions 3 --replication-factor 1"
docker compose exec -T kafka bash -lc "kafka-topics --bootstrap-server kafka:9092 --create --if-not-exists --topic censored_words --partitions 1 --replication-factor 1"

echo == Push censored words ==
(
echo {"word":"bad","action":"add"}
echo {"word":"ugly","action":"add"}
) | docker compose exec -T kafka bash -lc "kafka-console-producer --bootstrap-server kafka:9092 --topic censored_words"

echo == Block user: bob blocks alice ==
echo {"user":"bob","blocked":"alice","action":"block"} | docker compose exec -T kafka bash -lc "kafka-console-producer --bootstrap-server kafka:9092 --topic blocked_users"

echo == Produce test messages ==
(
echo {"message_id":"t1","sender":"alice","recipient":"bob","text":"hello bob","ts":1730000001}
echo {"message_id":"t2","sender":"carol","recipient":"bob","text":"this is bad","ts":1730000002}
echo {"message_id":"t3","sender":"dave","recipient":"carol","text":"ugly but true","ts":1730000003}
echo {"message_id":"t4","sender":"erin","recipient":"bob","text":"just hi","ts":1730000004}
) | docker compose exec -T kafka bash -lc "kafka-console-producer --bootstrap-server kafka:9092 --topic messages"

echo == Short pause for Faust to process ==
timeout /t 2 /nobreak >NUL

echo == Consume from filtered_messages (10s) ==
docker compose exec -T kafka kafka-console-consumer --bootstrap-server kafka:9092 --topic filtered_messages --from-beginning --timeout-ms 10000

echo == Done ==
exit /b 0
