import asyncio
import tempfile
import aiohttp
import os
import threading
import re
from flask import Flask, request, jsonify
from pyrogram import Client, filters
from pyrogram.types import Message
from pyrogram.handlers import MessageHandler  # For adding message handlers
from pytgcalls import PyTgCalls
from pytgcalls.types import MediaStream
from pytgcalls import filters as pt_filters
from pytgcalls.types.stream import StreamEnded  # <-- Added correct import

# Initialize Flask app
app = Flask(__name__)

# Define multiple Download APIs
DOWNLOAD_APIS = {
    'default': os.environ.get(
        'DOWNLOAD_API_URL',
        'https://frozen-youtube-api-search-link-b89x.onrender.com/download?url='
    ),
    'secondary': os.environ.get(
        'SECONDARY_DOWNLOAD_API_URL',
        'https://polite-tilly-vibeshiftbotss-a46821c0.koyeb.app/download?url='
    ),
    'tertiary': os.environ.get(
        'TERTIARY_DOWNLOAD_API_URL',
        'https://yt-api-pvt.vercel.app/api/down?url='
    )
}


# Caching setup for downloads
download_cache = {}

# Global variables for the async clients (to be created in the dedicated loop)
assistant = None
py_tgcalls = None
clients_initialized = False

# Global variable to track frozen check loop status
default_loop_started = False

global frozen_check_loop_started
frozen_check_loop_started = False

# Global dict to store status message IDs keyed by chat id.
stream_status_messages = {}

# Create a dedicated asyncio event loop for all async operations
tgcalls_loop = asyncio.new_event_loop()

def start_loop(loop):
    asyncio.set_event_loop(loop)
    loop.run_forever()

# Start the dedicated loop in its own daemon thread
tgcalls_thread = threading.Thread(target=start_loop, args=(tgcalls_loop,), daemon=True)
tgcalls_thread.start()

# Pending update handlers list.
pending_update_handlers = []

def delayed_on_update(filter_):
    """
    Decorator that defers registration of update handlers until py_tgcalls is ready.
    """
    def decorator(func):
        pending_update_handlers.append((filter_, func))
        return func
    return decorator

@delayed_on_update(pt_filters.stream_end())
async def stream_end_handler(_: PyTgCalls, update: StreamEnded):
    chat_id = update.chat_id
    try:
        # Leave the call first.
        await py_tgcalls.leave_call(chat_id)
        # Send a message indicating that the stream ended.
        await assistant.send_message(
            "@vcmusiclubot",
            f"Stream ended in chat id {chat_id}"
        )
    except Exception as e:
        print(f"Error leaving voice chat: {e}")

# --- Frozen Check Integration ---

# Global event to signal frozen check confirmation.
frozen_check_event = asyncio.Event()

async def restart_bot():
    """
    Triggers a bot restart by calling the new endpoint via GET method.
    """
    RESTART_ENDPOINT = os.getenv("RESTART_ENDPOINT", "https://vcmusicuser-uxyp.onrender.com/restart")
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(RESTART_ENDPOINT) as response:
                if response.status == 200:
                    print("Bot restart triggered successfully.")
                else:
                    print(f"Failed to trigger bot restart. Status code: {response.status}")
    except Exception as e:
        print(f"Error triggering bot restart: {e}")

async def frozen_check_loop():
    """
    Periodically sends a /frozen_check command to @vcmusiclubot.
    If the expected response is not received within 30 seconds,
    it triggers a restart.
    """
    while True:
        try:
            frozen_check_event.clear()
            await assistant.send_message("@vcmusiclubot", "/frozen_check")
            print("Sent /frozen_check command to @vcmusiclubot")
            try:
                await asyncio.wait_for(frozen_check_event.wait(), timeout=30)
                print("Received frozen check confirmation.")
            except asyncio.TimeoutError:
                print("Frozen check response not received. Restarting bot.")
                await restart_bot()
        except Exception as e:
            print(f"Error in frozen_check_loop: {e}")
        await asyncio.sleep(60)  # Wait 60 seconds before the next check.

# Handler to process incoming frozen check responses.
async def frozen_check_response_handler(client: Client, message: Message):
    if "frozen check successful ✨" in message.text:
        frozen_check_event.set()

async def download_audio(url: str, api_name: str) -> str:
    if api_name not in DOWNLOAD_APIS:
        raise ValueError(
            f"Unknown API key: {api_name!r}. "
            f"Choose from {list(DOWNLOAD_APIS.keys())}."
        )
    api_base = DOWNLOAD_APIS[api_name]
    cache_key = url
    if cache_key in download_cache:
        return download_cache[cache_key]

    temp_file = tempfile.NamedTemporaryFile(delete=False, suffix='.mp3')
    file_name = temp_file.name
    download_url = f"{api_base}{url}"
    timeout = aiohttp.ClientTimeout(total=90)

    try:
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.get(download_url) as response:
                response.raise_for_status()
                with open(file_name, 'wb') as f:
                    f.write(await response.read())

        download_cache[cache_key] = file_name
        return file_name
    except Exception as e:
        raise Exception(f"Download via '{api_name}' failed: {e}")

# Play helper: pass api_name, not a URL
async def play_media(chat_id: int, video_url: str, api_name: str):
    media_path = await download_audio(video_url, api_name)
    await py_tgcalls.play(
        chat_id,
        MediaStream(
            media_path,
            video_flags=MediaStream.Flags.IGNORE,
        )
    )



async def init_clients():
    """
    Lazily creates and starts the Pyrogram client and PyTgCalls instance
    on the dedicated event loop, registers pending update handlers and
    the frozen check response handler, and starts the frozen check loop.
    """
    global assistant, py_tgcalls, clients_initialized, frozen_check_loop_started
    if not clients_initialized:
        assistant = Client(
            "assistant_account",
            session_string=os.environ.get("ASSISTANT_SESSION", "BQHDLbkAPXfWdfBWiuTLZY8GIUyH9wef5Xb2AYCe1OnF9GWc_DaV0FA-pqam2za85Dn1i8a9wKF38rBeYbBDH5cHUSPMoFgGTCok0me7UpB0wPd_I8PAu0FP5kvPCe5115139qLV67uOjh5ESbEax5gtqXqlHUucW_FNChDmgtBxypOJvxGQq-sWDVqTjA2XD1kTF3GBAgz586Pl4dxAA3_a9xLdG_7d_HLjn_5Hl_fVBiApGMzaoYrSOFxXvYsYLlplweI6hXYUckHQaeikFmFZN9pdmsLnF76DKwPk0iyQ2S0FXYVnYk277QgAq61EbW__cVcAVitJAcRR6jz7JZw4ytR71wAAAAGHTif4AA")
        )
        await assistant.start()
        # Add a message handler to catch frozen check responses from @vcmusiclubot.
        assistant.add_handler(
            MessageHandler(frozen_check_response_handler, filters=filters.chat("@vcmusiclubot") & filters.text)
        )
        py_tgcalls = PyTgCalls(assistant)
        await py_tgcalls.start()
        clients_initialized = True
        for filter_, handler in pending_update_handlers:
            py_tgcalls.on_update(filter_)(handler)
    if not frozen_check_loop_started:
        tgcalls_loop.create_task(frozen_check_loop())
        frozen_check_loop_started = True


@app.route('/play', methods=['GET'])
def play():
    chatid    = request.args.get('chatid')
    video_url = request.args.get('url')
    # If 'api' is missing or blank, this defaults to '1'
    api_param = request.args.get('api') or '1'

    # 1) Validate required params
    if not chatid or not video_url:
        return jsonify({'error': 'Missing chatid or url parameter'}), 400
    try:
        chat_id = int(chatid)
    except ValueError:
        return jsonify({'error': 'Invalid chatid parameter'}), 400

    # 2) Map numeric selector → DOWNLOAD_APIS key
    api_map = {'1': 'default', '2': 'secondary', '3': 'tertiary'}
    if api_param not in api_map:
        return jsonify({
            'error': f"Invalid api '{api_param}'. Choose 1, 2 or 3."
        }), 400
    api_key = api_map[api_param]

    # 3) Initialize clients and start playback
    try:
        asyncio.run_coroutine_threadsafe(init_clients(), tgcalls_loop).result()
        asyncio.run_coroutine_threadsafe(
            play_media(chat_id, video_url, api_key),
            tgcalls_loop
        ).result()
    except Exception as e:
        return jsonify({'error': str(e)}), 500

    return jsonify({
        'message':      'Playing media',
        'chatid':       chatid,
        'url':          video_url,
        'api_selected': api_param
    })


@app.route('/stop', methods=['GET'])
def stop():
    chatid = request.args.get('chatid')
    if not chatid:
        return jsonify({'error': 'Missing chatid parameter'}), 400
    try:
        chat_id = int(chatid)
    except ValueError:
        return jsonify({'error': 'Invalid chatid parameter'}), 400

    try:
        if not clients_initialized:
            asyncio.run_coroutine_threadsafe(init_clients(), tgcalls_loop).result()

        async def leave_call_wrapper(cid):
            await asyncio.sleep(0)
            return await py_tgcalls.leave_call(cid)
        asyncio.run_coroutine_threadsafe(leave_call_wrapper(chat_id), tgcalls_loop).result()
    except Exception as e:
        return jsonify({'error': str(e)}), 500

    return jsonify({'message': 'Stopped media', 'chatid': chatid})



@app.route('/join', methods=['GET'])
def join_endpoint():
    chat = request.args.get('chat')
    if not chat:
        return jsonify({'error': 'Missing chat parameter'}), 400

    if re.match(r"https://t\.me/[\w_]+/?", chat):
        chat = chat.split("https://t.me/")[1].strip("/")
    elif chat.startswith("@"):
        chat = chat[1:]

    try:
        asyncio.run_coroutine_threadsafe(init_clients(), tgcalls_loop).result()

        async def join_chat():
            await assistant.join_chat(chat)
        asyncio.run_coroutine_threadsafe(join_chat(), tgcalls_loop).result()
    except Exception as error:
        error_message = str(error)
        if "USERNAME_INVALID" in error_message:
            return jsonify({'error': 'Invalid username or link. Please check and try again.'}), 400
        elif "INVITE_HASH_INVALID" in error_message:
            return jsonify({'error': 'Invalid invite link. Please verify and try again.'}), 400
        elif "USER_ALREADY_PARTICIPANT" in error_message:
            return jsonify({'message': f"You are already a member of {chat}."}), 200
        else:
            return jsonify({'error': error_message}), 500

    return jsonify({'message': f"Successfully Joined Group/Channel: {chat}"})

@app.route('/pause', methods=['GET'])
def pause():
    chatid = request.args.get('chatid')
    if not chatid:
        return jsonify({'error': 'Missing chatid parameter'}), 400
    try:
        chat_id = int(chatid)
    except ValueError:
        return jsonify({'error': 'Invalid chatid parameter'}), 400

    try:
        if not clients_initialized:
            asyncio.run_coroutine_threadsafe(init_clients(), tgcalls_loop).result()

        async def pause_call(cid):
            # Call the official pause() method.
            return await py_tgcalls.pause(cid)
        asyncio.run_coroutine_threadsafe(pause_call(chat_id), tgcalls_loop).result()
    except Exception as e:
        return jsonify({'error': str(e)}), 500

    return jsonify({'message': 'Paused media', 'chatid': chatid})

@app.route('/resume', methods=['GET'])
def resume():
    chatid = request.args.get('chatid')
    if not chatid:
        return jsonify({'error': 'Missing chatid parameter'}), 400
    try:
        chat_id = int(chatid)
    except ValueError:
        return jsonify({'error': 'Invalid chatid parameter'}), 400

    try:
        if not clients_initialized:
            asyncio.run_coroutine_threadsafe(init_clients(), tgcalls_loop).result()

        async def resume_call(cid):
            # Call the official resume() method.
            return await py_tgcalls.resume(cid)
        asyncio.run_coroutine_threadsafe(resume_call(chat_id), tgcalls_loop).result()
    except Exception as e:
        return jsonify({'error': str(e)}), 500

    return jsonify({'message': 'Resumed media', 'chatid': chatid})

@app.route('/cache', methods=['GET'])
def cache_song():
    url = request.args.get('url')
    if not url:
        return jsonify({'error': 'Missing url parameter'}), 400

    errors = {}

    # 1) Try default API
    try:
        file_path = asyncio.run_coroutine_threadsafe(
            download_audio(url, 'default'),
            tgcalls_loop
        ).result()
        return jsonify({
            'message':    'Song cached successfully',
            'url':        url,
            'api_used':   'default'
        })
    except Exception as e:
        errors['default'] = str(e)

    # 2) Fallback to secondary API
    try:
        file_path = asyncio.run_coroutine_threadsafe(
            download_audio(url, 'secondary'),
            tgcalls_loop
        ).result()
        return jsonify({
            'message':    'Song cached successfully',
            'url':        url,
            'api_used':   'secondary'
        })
    except Exception as e:
        errors['secondary'] = str(e)

    # 3) Both failed
    return jsonify({
        'error':   'Download failed on both default and secondary APIs',
        'details': errors
    }), 500

if __name__ == '__main__':
    asyncio.run_coroutine_threadsafe(init_clients(), tgcalls_loop).result()
    port = int(os.environ.get("PORT", 8000))
    app.run(host="0.0.0.0", port=port)
