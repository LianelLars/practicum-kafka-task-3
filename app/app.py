import os
import re
import time

import faust

APP_ID = 'chat-filter'
BROKER = f'kafka://{os.getenv("KAFKA_BROKER", "kafka:9092")}'

app = faust.App(
    APP_ID,
    broker=BROKER,
    value_serializer='json',
    store='memory://',
)


class Message(faust.Record, serializer='json'):
    message_id: str
    sender: str
    recipient: str
    text: str
    ts: float


class BlockEvent(faust.Record, serializer='json'):
    user: str
    blocked: str
    action: str


class WordUpdate(faust.Record, serializer='json'):
    word: str
    action: str


messages_topic = app.topic(
    'messages',
    value_type=Message,
    partitions=3
)
filtered_messages_topic = app.topic(
    'filtered_messages',
    value_type=Message,
    partitions=3
)
blocked_users_topic = app.topic(
    'blocked_users',
    value_type=BlockEvent,
    partitions=3
)
censored_words_topic = app.topic(
    'censored_words',
    value_type=WordUpdate,
    partitions=1
)

blocked_by_user = app.Table(
    'blocked_by_user',
    default=list,
    partitions=3
)
censored_words = app.Table(
    'censored_words_table',
    default=list,
    partitions=1
)

_regex_cache = {
    'pattern': None,
    'words_snapshot': None
}


def censor_text(text: str) -> str:
    words = list(set(censored_words['all']))
    if not words:
        return text
    snapshot = tuple(sorted(words))
    if _regex_cache['words_snapshot'] != snapshot:
        escaped = [re.escape(w) for w in words if w]
        if escaped:
            pattern = r'\b(' + '|'.join(escaped) + r')\b'
            _regex_cache['pattern'] = re.compile(pattern, flags=re.IGNORECASE)
            _regex_cache['words_snapshot'] = snapshot
        else:
            _regex_cache['pattern'] = None
            _regex_cache['words_snapshot'] = snapshot
    pat = _regex_cache['pattern']
    if not pat:
        return text
    return pat.sub(lambda m: '*' * len(m.group(0)), text)


@app.agent(blocked_users_topic)
async def update_blocked(events):
    async for evt in events:
        current = set(blocked_by_user[evt.user])
        if evt.action == 'block':
            current.add(evt.blocked)
            app.logger.info(
                f'User {evt.user} blocked {evt.blocked}'
            )
        elif evt.action == 'unblock':
            current.discard(evt.blocked)
            app.logger.info(
                f'User {evt.user} unblocked {evt.blocked}'
            )
        else:
            app.logger.warning(
                f'Unknown action in BlockEvent: {evt.action}'
            )
        blocked_by_user[evt.user] = list(sorted(current))


@app.agent(censored_words_topic)
async def update_words(updates):
    async for upd in updates:
        current = set(censored_words['all'])
        if upd.action == 'add':
            if upd.word:
                current.add(upd.word.lower())
                app.logger.info(
                    f'Added banned word: {upd.word}'
                )
        elif upd.action == 'remove':
            current.discard(upd.word.lower())
            app.logger.info(
                f'Removed banned word: {upd.word}'
            )
        else:
            app.logger.warning(
                f'Unknown action in WordUpdate: {upd.action}'
            )
        censored_words['all'] = list(sorted(current))


@app.agent(messages_topic)
async def process_messages(stream):
    async for msg in stream:
        blocks = set(blocked_by_user[msg.recipient])
        if msg.sender in blocks:
            app.logger.info(
                f'Dropped {msg.message_id}: '
                f'{msg.sender} blocked by {msg.recipient}'
            )
            continue
        new_text = censor_text(msg.text or '')
        out = Message(
            message_id=msg.message_id,
            sender=msg.sender,
            recipient=msg.recipient,
            text=new_text,
            ts=msg.ts,
        )
        await filtered_messages_topic.send(value=out)
        app.logger.info(
            f'Delivered {msg.message_id} to filtered_messages'
        )


@app.page('/health')
async def health(web, request):
    return web.json(
        {
            'status': 'ok',
            'time': time.time()
        }
    )


@app.page('/state')
async def state(web, request):
    return web.json({
        'blocked_by_user': {k: v for k, v in blocked_by_user.items()},
        'censored_words': censored_words['all'],
    })


@app.page('/censor/add')
async def http_add_word(web, request):
    data = await request.json()
    word = (data or {}).get('word', '').strip()
    if not word:
        return web.json({'ok': False, 'error': 'word is required'}, status=400)
    await censored_words_topic.send(value=WordUpdate(word=word, action='add'))
    return web.json({'ok': True})


@app.page('/censor/remove')
async def http_remove_word(web, request):
    data = await request.json()
    word = (data or {}).get('word', '').strip()
    if not word:
        return web.json({'ok': False, 'error': 'word is required'}, status=400)
    await censored_words_topic.send(
        value=WordUpdate(
            word=word,
            action='remove'
        )
    )
    return web.json({'ok': True})


@app.page('/block')
async def http_block(web, request):
    data = await request.json()
    user = (data or {}).get('user', '').strip()
    blocked = (data or {}).get('blocked', '').strip()
    if not user or not blocked:
        return web.json(
            {'ok': False, 'error': 'user & blocked required'},
            status=400
        )
    await blocked_users_topic.send(
        value=BlockEvent(
            user=user,
            blocked=blocked,
            action='block'
        )
    )
    return web.json({'ok': True})


@app.page('/unblock')
async def http_unblock(web, request):
    data = await request.json()
    user = (data or {}).get('user', '').strip()
    blocked = (data or {}).get('blocked', '').strip()
    if not user or not blocked:
        return web.json(
            {'ok': False, 'error': 'user & blocked required'},
            status=400
        )
    await blocked_users_topic.send(
        value=BlockEvent(
            user=user,
            blocked=blocked,
            action='unblock'
        )
    )
    return web.json({'ok': True})


if __name__ == '__main__':
    app.main()
