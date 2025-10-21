import json
import os
import time

from kafka import KafkaProducer

BOOTSTRAP = os.getenv('KAFKA_BROKER', 'kafka:9092')

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
)


def send(topic, value):
    print(f'-> {topic}: {value}')
    producer.send(topic, value=value)


def main():
    send('censored_words', {'word': 'bad', 'action': 'add'})
    send('censored_words', {'word': 'secret', 'action': 'add'})
    time.sleep(0.5)

    send(
        'blocked_users',
        {
            'user': 'bob',
            'blocked': 'alice',
            'action': 'block'
        }
    )
    time.sleep(0.5)

    now = time.time()
    msgs = [
        {
            'message_id': 'm1',
            'sender': 'alice',
            'recipient': 'bob',
            'text': 'hello bob, this is a secret',
            'ts': now
        },
        {
            'message_id': 'm2',
            'sender': 'dave',
            'recipient': 'bob',
            'text': 'hi bob, have a BAD day',
            'ts': now+1
        },
        {
            'message_id': 'm3',
            'sender': 'alice',
            'recipient': 'carol',
            'text': 'nothing bad here',
            'ts': now+2
        },
        {
            'message_id': 'm4',
            'sender': 'erin',
            'recipient': 'carol',
            'text': 'no censorship needed',
            'ts': now+3
        },
    ]
    for m in msgs:
        send('messages', m)
    producer.flush()
    print('Done. Check "filtered_messages".')


if __name__ == '__main__':
    main()
