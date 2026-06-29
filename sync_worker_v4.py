


# @title # **Run Sync worker**





import os
import requests
import time
import io
import json
import zipfile
from google.oauth2.credentials import Credentials
from googleapiclient.discovery import build
from googleapiclient.http import MediaIoBaseUpload
from dotenv import load_dotenv
from concurrent.futures import ThreadPoolExecutor
import threading
import re
import subprocess

try:
    from tqdm import tqdm
except ImportError:
    class tqdm:
        def __init__(self, total, initial=0, desc="", unit="", leave=True, bar_format=None):
            self.total = total
            self.n = initial
            self.desc = desc
            self.postfix = ""
            self.display()

        def update(self, amount=1):
            self.n += amount
            self.display()

        def set_postfix_str(self, text):
            self.postfix = text
            self.display()

        def display(self):
            percent = 100.0 * self.n / self.total if self.total > 0 else 0.0
            print(f"\r\033[K{self.desc} | {self.n}/{self.total} ({percent:.1f}%) | {self.postfix}", end="", flush=True)

        def write(self, msg):
            print(f"\r\033[K{msg}")
            self.display()

        def close(self):
            print()

# Load environment variables
load_dotenv()

"""
🚀 AniClips Sync Worker (v4.9)
Purpose: Replicate clips from GitHub to Google Drive & Telegram.
Integrated with the Global Worker Fleet for real-time monitoring.
"""

def get_config(name, default=None):
    """
    Broadened configuration fetcher.
    1. Checks Environment Variables
    2. Checks __main__ scope (Colab support)
    3. Checks globals
    """
    # 1. Try environment variables
    val = os.environ.get(name)
    if val: return val

    # 2. Try the __main__ scope (where Colab notebook variables live)
    try:
        import __main__
        if hasattr(__main__, name):
            return getattr(__main__, name)
    except: pass

    # 3. Try module-level globals (fallback)
    return globals().get(name) or default

# --- CORE CONFIGURATION ---
BACKEND_URL = get_config("BACKEND_URL", "https://aniclip-backend.onrender.com")
BACKEND_BASE = f"{BACKEND_URL}/api/production/worker"
ADMIN_KEY = get_config("ADMIN_KEY")
HEADERS = {"Authorization": f"Bearer {ADMIN_KEY}"}
overwriteGithub = get_config("overwriteGithub")  # Set to True to use raw GitHub URLs directly, skipping jsDelivr


# --- TELEGRAM LOCAL BOT API SERVER CONFIG ---
TG_CHAT_ID = get_config("TG_CHAT_ID")
_use_local_tg_val = get_config("USE_LOCAL_TG", "True")
if isinstance(_use_local_tg_val, bool):
    USE_LOCAL_TG = _use_local_tg_val
else:
    USE_LOCAL_TG = str(_use_local_tg_val).lower() in ("true", "1", "yes")
TG_API_URL = get_config("TG_API_URL", "https://api.telegram.org")
TG_LOCAL_PORT = int(get_config("TG_LOCAL_PORT", "8081"))

_tg_server_process = None



def start_local_tg_server(port=8081):
    """Launches the official Telegram Bot API local server binary as a background subprocess.
    Requires the 'telegram-bot-api' binary to be present (downloaded in the Colab setup cell).
    Requires API_ID and API_HASH to be set via get_config().
    """
    global _tg_server_process

    api_id = get_config("API_ID")
    api_hash = get_config("API_HASH")

    if not api_id or not api_hash:
        print("❌ API_ID and API_HASH must be set to use the local Telegram Bot API server.")
        return False

    # Check if binary exists
    binary_path = './telegram-bot-api'
    if not os.path.isfile(binary_path):
        print("❌ telegram-bot-api binary not found. Please download it in the setup cell:")
        print("   !wget -q https://github.com/jakbin/telegram-bot-api-binary/releases/latest/download/telegram-bot-api -O telegram-bot-api")
        print("   !chmod +x telegram-bot-api")
        return False

    # Launch the server as a background process
    cmd = [
        binary_path,
        f'--api-id={api_id}',
        f'--api-hash={api_hash}',
        f'--http-port={port}',
        '--local',
    ]

    try:
        _tg_server_process = subprocess.Popen(
            cmd,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        print(f"⏳ Starting Telegram Bot API server on port {port} (pid: {_tg_server_process.pid})...")
    except Exception as e:
        print(f"❌ Failed to start telegram-bot-api binary: {e}")
        return False

    # Poll until the server is alive (max 30 seconds)
    server_url = f"http://127.0.0.1:{port}"
    for i in range(30):
        try:
            res = requests.get(server_url, timeout=2)
            # Any response (even 404) means the server is up
            print(f"✅ Telegram Bot API local server is live on {server_url}")
            return True
        except:
            time.sleep(1)

    print("❌ Telegram Bot API server failed to start within 30 seconds.")
    return False

if USE_LOCAL_TG:
    if start_local_tg_server(TG_LOCAL_PORT):
        TG_API_URL = f"http://127.0.0.1:{TG_LOCAL_PORT}"
        print(f"🔗 Telegram uploads routed to local server: {TG_API_URL}")
    else:
        print("⚠️ Falling back to public Telegram API (50MB limit applies).")

# Dynamically gather all available bot tokens (e.g. TG_BOT_TOKEN, TG_BOT_TOKEN2, TG_BOT_TOKEN3, etc.)
TG_BOT_TOKENS = []
# Start with primary TG_BOT_TOKEN
primary_token = get_config("TG_BOT_TOKEN")
if primary_token:
    TG_BOT_TOKENS.append(primary_token)

# Scan environment, globals, and __main__ for other tokens matching TG_BOT_TOKEN\d*
all_possible_keys = list(os.environ.keys())
try:
    import __main__
    all_possible_keys.extend([k for k in dir(__main__) if not k.startswith('__')])
except: pass
all_possible_keys.extend(list(globals().keys()))

token_keys = sorted(list(set([k for k in all_possible_keys if re.match(r"^TG_BOT_TOKEN\d*$", k)])))
for k in token_keys:
    val = get_config(k)
    if val and val not in TG_BOT_TOKENS:
        TG_BOT_TOKENS.append(val)

print(f"🤖 Loaded {len(TG_BOT_TOKENS)} Telegram Bot Token(s) for rate-limit distribution.")

token_lock = threading.Lock()
token_counter = 0

active_pbar = None
def safe_log(msg):
    global active_pbar
    if active_pbar is not None:
        active_pbar.write(msg)
    else:
        print(msg)

# --- SYNC FLEET CONFIG ---
WORKER_ID = f"Sync-worker-{os.getpid()}"
WORKER_NAME = get_config("WORKER_NAME") or get_config("SYNC_WORKER_NAME", "Sync-Guardian-V1")

# --- THREAD POOL CONFIG ---
try:
    THREAD_COUNT = int(get_config("THREAD_COUNT", 8))
except (ValueError, TypeError):
    THREAD_COUNT = 8

try:
    COLD_THREAD_COUNT = int(get_config("COLD_THREAD_COUNT", 32))
except (ValueError, TypeError):
    COLD_THREAD_COUNT = 32

# --- GOOGLE DRIVE CONFIG ---
# Support two formats:
#   1. Colab: GDRIVE_CREDS = {"client_id": ..., "client_secret": ..., "refresh_token": ...}
#   2. Env vars: GDRIVE_CLIENT_ID, GDRIVE_CLIENT_SECRET, GDRIVE_REFRESH_TOKEN
_colab_creds = get_config("GDRIVE_CREDS")
if isinstance(_colab_creds, dict):
    # Colab dict format — use it directly, just ensure token_uri is present
    GDRIVE_CREDS = {**_colab_creds, "token_uri": "https://oauth2.googleapis.com/token"}
else:
    # Individual env var format
    GDRIVE_CREDS = {
        "client_id": get_config("GDRIVE_CLIENT_ID"),
        "client_secret": get_config("GDRIVE_CLIENT_SECRET"),
        "refresh_token": get_config("GDRIVE_REFRESH_TOKEN"),
        "token_uri": "https://oauth2.googleapis.com/token",
    }

def send_heartbeat(status_message, progress=0):
    """Updates the global worker fleet dashboard in real-time."""
    try:
        data = {
            "worker_id": WORKER_ID,
            "name": WORKER_NAME,
            "status": "PROCESSING",
            "status_message": status_message,
            "progress": progress
        }
        requests.post(f"{BACKEND_URL}/api/production/worker/heartbeat",
                      json=data, headers=HEADERS, timeout=5)
    except: pass

def poll_episode_task():
    """Fetch a single episode task from the backend hub (like Titan's poll)."""
    try:
        url = f"{BACKEND_BASE}/sync/pending?worker_id={WORKER_ID}"
        res = requests.get(url, headers=HEADERS, timeout=15)
        if res.status_code == 200:
            data = res.json()
            task = data.get("task")
            if task:
                return task
            else:
                print(f"⚠️ Backend returned 200 but no task: {data}")
                return None
        else:
            print(f"⚠️ Backend returned status {res.status_code}: {res.text}")
            return None
    except Exception as e:
        print(f"❌ Error polling backend: {e}")
        return None

def fetch_episode_progress(episode_id):
    """Fetch clip-level progress for an episode (like Titan's /tasks/:id/progress)."""
    try:
        url = f"{BACKEND_BASE}/sync/episode/{episode_id}/progress"
        res = requests.get(url, headers=HEADERS, timeout=15)
        if res.status_code == 200:
            return res.json()
        return None
    except Exception as e:
        print(f"❌ Error fetching episode progress: {e}")
        return None

def register_batch(batch):
    """Send a batch of sync results to the backend in one transaction (like Titan's bulkIngest)."""
    try:
        url = f"{BACKEND_BASE}/sync/register-batch"
        payload = {
            "provider": "GDRIVE",
            "batch": batch  # [ { clip_id, results: { hq, preview, hover, thumbnail } }, ... ]
        }
        res = requests.post(url, json=payload, headers=HEADERS, timeout=30)
        if res.ok:
            print(f"✅ Batch ingested: {len(batch)} clips")
            return True
        else:
            print(f"❌ Batch registration failed: {res.text}")
            return False
    except Exception as e:
        print(f"❌ Batch registration error: {e}")
        return False

def upload_to_tg(file_data, filename, caption=None, max_retries=5):
    """Upload segment to the Telegram Cold Storage channel with retry logic and token cycling."""
    data = {'chat_id': TG_CHAT_ID}
    if caption:
        data['caption'] = caption

    global token_counter
    with token_lock:
        start_idx = token_counter % len(TG_BOT_TOKENS) if TG_BOT_TOKENS else 0
        token_counter += 1

    for attempt in range(max_retries):
        if not TG_BOT_TOKENS:
            safe_log("❌ No Telegram Bot Tokens configured.")
            return None

        token_idx = (start_idx + attempt) % len(TG_BOT_TOKENS)
        current_token = TG_BOT_TOKENS[token_idx]
        url = f"{TG_API_URL}/bot{current_token}/sendDocument"

        try:
            files = {'document': (filename, file_data)}
            res = requests.post(url, data=data, files=files, timeout=30)

            if res.status_code == 429:
                err_data = res.json()
                retry_after = err_data.get("parameters", {}).get("retry_after", 10)

                if len(TG_BOT_TOKENS) > 1 and attempt < len(TG_BOT_TOKENS) - 1:
                    safe_log(f"⏳ Telegram Rate Limit hit on token {token_idx+1}/{len(TG_BOT_TOKENS)}. Retrying immediately with next token...")
                    continue
                else:
                    safe_log(f"⏳ Telegram Rate Limit hit on all tokens. Sleeping for {retry_after}s before retry (Attempt {attempt+1}/{max_retries})...")
                    time.sleep(retry_after + 1)  # Buffer of 1 second
                    continue

            if not res.ok:
                safe_log(f"❌ Telegram API Error: {res.text}")
                if len(TG_BOT_TOKENS) > 1 and attempt < len(TG_BOT_TOKENS) - 1:
                    safe_log(f"⚠️ Request failed on token {token_idx+1}. Trying next token...")
                    continue
                return None

            return res.json().get("result", {}).get("document", {}).get("file_id")

        except Exception as e:
            safe_log(f"❌ Telegram Upload Failed on attempt {attempt+1} using token {token_idx+1}: {e}")
            if len(TG_BOT_TOKENS) > 1 and attempt < len(TG_BOT_TOKENS) - 1:
                safe_log("⚠️ Exception occurred. Trying next token...")
                continue
            time.sleep(5)

    safe_log(f"❌ Telegram Upload completely failed after {max_retries} attempts.")
    return None

def get_or_create_gdrive_folder(service, folder_name, parent_id=None):
    """Finds a GDrive folder by name and parent, or creates it if it doesn't exist."""
    query = f"mimeType='application/vnd.google-apps.folder' and name='{folder_name}' and trashed=false"
    if parent_id:
        query += f" and '{parent_id}' in parents"

    try:
        results = service.files().list(q=query, spaces='drive', fields='files(id, name)').execute()
        files = results.get('files', [])
        if files:
            return files[0].get('id')

        file_metadata = {
            'name': folder_name,
            'mimeType': 'application/vnd.google-apps.folder'
        }
        if parent_id:
            file_metadata['parents'] = [parent_id]

        folder = service.files().create(body=file_metadata, fields='id').execute()
        return folder.get('id')
    except Exception as e:
        print(f"❌ Failed to get/create folder '{folder_name}': {e}")
        return None

def upload_to_gdrive(service, file_data, filename, parent_id=None):
    """Upload segment to the Google Drive Warm Storage tier."""
    try:
        media = MediaIoBaseUpload(io.BytesIO(file_data), mimetype='application/octet-stream', resumable=True)
        file_metadata = {'name': filename}
        if parent_id:
            file_metadata['parents'] = [parent_id]
        file = service.files().create(body=file_metadata, media_body=media, fields='id').execute()
        return file.get('id')
    except Exception as e:
        print(f"❌ GDrive Upload Failed: {e}")
        return None


def convert_to_raw_github_url(url, use_refs=False):
    """Converts jsDelivr CDN URLs to raw GitHub URLs."""
    if "cdn.jsdelivr.net/gh/" in url:
        url = url.replace("cdn.jsdelivr.net/gh/", "raw.githubusercontent.com/")
        base_idx = url.find("raw.githubusercontent.com/")
        if base_idx != -1:
            after_base = url[base_idx + len("raw.githubusercontent.com/"):]
            parts = after_base.split('/', 2)
            if len(parts) >= 2 and '@' in parts[1]:
                repo, commit = parts[1].split('@', 1)
                if use_refs:
                    parts[1] = f"{repo}/refs/heads/{commit}"
                else:
                    parts[1] = f"{repo}/{commit}"
                new_after_base = '/'.join(parts)
                url = url[:base_idx + len("raw.githubusercontent.com/")] + new_after_base
    elif "raw.githubusercontent.com/" in url and use_refs:
        base_idx = url.find("raw.githubusercontent.com/")
        after_base = url[base_idx + len("raw.githubusercontent.com/"):]
        parts = after_base.split('/', 3)
        if len(parts) >= 4 and "refs/heads" not in url:
            parts[2] = f"refs/heads/{parts[2]}"
            new_after_base = '/'.join(parts)
            url = url[:base_idx + len("raw.githubusercontent.com/")] + new_after_base
    return url

def get_adjacent_repo_urls(url):
    """Finds adjacent repository numbers (e.g. storage-000158 -> ±1 to ±10)."""
    match = re.search(r"aniclip-v4-storage-(\d+)", url)
    if not match:
        return []
    repo_num_str = match.group(1)
    repo_num = int(repo_num_str)

    fallbacks = []
    # Try adjacent numbers up to range 10: -1, +1, -2, +2, ... -10, +10
    for i in range(1, 11):
        for adj in [repo_num - i, repo_num + i]:
            if adj > 0:
                adj_str = f"{adj:06d}"
                fallback_url = url.replace(f"aniclip-v4-storage-{repo_num_str}", f"aniclip-v4-storage-{adj_str}")
                fallbacks.append(fallback_url)
    return fallbacks



repo_override_lock = threading.Lock()
active_repo_override = {}

def get_override_url(url, anime_slug, ep_num):
    """Replaces the repository in the URL with the active override, if exists."""
    key = f"{anime_slug}_ep{ep_num}"
    with repo_override_lock:
        override_repo = active_repo_override.get(key)
    if not override_repo:
        return url

    match = re.search(r"aniclip-v4-storage-(\d+)", url)
    if not match:
        return url
    repo_num_str = match.group(1)
    return url.replace(f"aniclip-v4-storage-{repo_num_str}", override_repo)

def set_repo_override(url, anime_slug, ep_num):
    """Sets the active repository override based on a successful URL."""
    match = re.search(r"aniclip-v4-storage-\d+", url)
    if not match:
        return
    repo_name = match.group(0)
    key = f"{anime_slug}_ep{ep_num}"
    with repo_override_lock:
        active_repo_override[key] = repo_name

def clear_repo_override(anime_slug, ep_num):
    """Clears the active repository override."""
    key = f"{anime_slug}_ep{ep_num}"
    with repo_override_lock:
        if key in active_repo_override:
            active_repo_override[key] = None

def build_attempts_list(base_url, anime_slug, ep_num):
    key = f"{anime_slug}_ep{ep_num}"
    with repo_override_lock:
        override_repo = active_repo_override.get(key)

    attempts = []

    # Helper to add attempts for a given repository base URL
    def add_attempts_for_url(url, attempt_type):
        if overwriteGithub:
            attempts.append((convert_to_raw_github_url(url, use_refs=False), attempt_type, 0))
            attempts.append((convert_to_raw_github_url(url, use_refs=True), attempt_type, 0))
        else:
            attempts.append((url, attempt_type, 0))
            attempts.append((convert_to_raw_github_url(url, use_refs=False), attempt_type, 0))
            attempts.append((convert_to_raw_github_url(url, use_refs=True), attempt_type, 0))

    if override_repo:
        # Scenario A: Override is active
        override_url = get_override_url(base_url, anime_slug, ep_num)
        add_attempts_for_url(override_url, "override")

        # Original backend URL fallback (in case mismatch ended)
        add_attempts_for_url(base_url, "original")
    else:
        # Scenario B: No override is active
        if overwriteGithub:
            add_attempts_for_url(base_url, "original")
        else:
            attempts.append((base_url, "original", 0))
            attempts.append((base_url, "original_retry1", 0))
            attempts.append((base_url, "original_retry2", 5))
            attempts.append((convert_to_raw_github_url(base_url, use_refs=False), "original", 0))
            attempts.append((convert_to_raw_github_url(base_url, use_refs=True), "original", 0))

    # Adjacent repositories as the last resort
    adj_urls = get_adjacent_repo_urls(base_url)
    for adj_url in adj_urls:
        add_attempts_for_url(adj_url, "adjacent")

    return attempts

def sync_single_clip(clip_data, ep_folder_id, anime_slug, serial, ep_num, anime_title):
    """Downloads and uploads all 4 variants of a clip with error retries and direct URL fallbacks."""
    clip_id = clip_data['clip_id']
    sync_results = {}
    success = True

    # Thread-local GDrive service instance
    try:
        creds = Credentials.from_authorized_user_info(GDRIVE_CREDS)
        service = build('drive', 'v3', credentials=creds)
    except Exception as e:
        safe_log(f"❌ Failed to build GDrive service in thread for clip {clip_id}: {e}")
        return clip_id, None, False

    for variant, remote_path in clip_data['variants'].items():
        base_url = clip_data['download_url'].replace(clip_data['variants']['hq'], remote_path)
        file_data = None

        attempts = build_attempts_list(base_url, anime_slug, ep_num)

        download_success = False
        for i, (url, attempt_type, delay) in enumerate(attempts):
            if delay > 0:
                time.sleep(delay)

            try:
                if attempt_type == "adjacent" and i > 0 and attempts[i-1][1] != "adjacent":
                    safe_log(f"🔍 Variant {variant} for clip {clip_id} not found on primary. Searching adjacent repositories...")

                file_res = requests.get(url, timeout=20)
                if file_res.ok:
                    file_data = file_res.content
                    download_success = True

                    if attempt_type.startswith("override"):
                        pass
                    elif attempt_type.startswith("original"):
                        clear_repo_override(anime_slug, ep_num)
                    elif attempt_type.startswith("adjacent"):
                        set_repo_override(url, anime_slug, ep_num)
                        safe_log(f"✅ Resolved clip {clip_id} ({variant}) via adjacent repo fallback -> {active_repo_override.get(f'{anime_slug}_ep{ep_num}')}")

                    break
            except Exception as e:
                pass

        if not download_success:
            safe_log(f"❌ Failed variant {variant} for clip {clip_id}: All download attempts failed.")
            success = False
            continue

        try:
            filename = f"{anime_slug}_({clip_id})_{variant}.bin" if variant != 'thumbnail' else f"{anime_slug}_({clip_id}).ebp"

            # Upload
            anime_slug_tag = anime_slug.replace('-', '_')
            clip_id_tag = clip_id.replace('-', '_')
            caption = f"#warm #{anime_slug_tag} #ep{ep_num} #clip_{serial} #clip_{clip_id_tag} #{variant}\n\nTitle: {anime_title}\nClip: {anime_slug}-ep{ep_num}-{serial}\nClip ID: #{clip_id}\nComponent: {variant}"

            gd_id = upload_to_gdrive(service, file_data, filename, ep_folder_id)
            tg_id = upload_to_tg(file_data, filename, caption=caption)

            if gd_id or tg_id:
                res_str = ""
                if gd_id: res_str += f"gd={gd_id}"
                if tg_id: res_str += f"{'&' if gd_id else ''}tg={tg_id}"
                sync_results[variant] = res_str
            else:
                success = False
        except Exception as e:
            safe_log(f"❌ Failed variant upload {variant} for clip {clip_id}: {e}")
            success = False

    return clip_id, (sync_results if success and sync_results else None), success

def run_sync_loop():
    print(f"🚀 AniClips Sync Worker [{WORKER_ID}] Initialized")
    print(f"📍 Targeting Backend: {BACKEND_URL}")
    send_heartbeat("Initializing GDrive...")

    # Initialize GDrive Service
    try:
        creds = Credentials.from_authorized_user_info(GDRIVE_CREDS)
        drive_service = build('drive', 'v3', credentials=creds)
        print("✅ GDrive Service Connected")
    except Exception as e:
        print(f"❌ Failed to connect to GDrive: {e}")
        send_heartbeat("Error: GDrive Auth Failed")
        return

    BATCH_SIZE = 36  # Flush to DB every 36 clips (like Titan's batch_size >= 35)

    def package_and_upload_thumbnails(anime_slug, ep_num, anime_id, all_clips, drive_service, ep_folder_id, anime_title):
        print(f"📦 Packaging thumbnails for {anime_slug} Ep {ep_num}...")
        zip_buffer = io.BytesIO()
        with zipfile.ZipFile(zip_buffer, 'w', zipfile.ZIP_DEFLATED) as zf:
            for clip in all_clips:
                clip_id = clip['clip_id']
                variant_path = clip.get('variants', {}).get('thumbnail')
                if not variant_path: continue

                base_url = clip['download_url'].replace(clip['variants']['hq'], variant_path)
                attempts = build_attempts_list(base_url, anime_slug, ep_num)

                for url, attempt_type, delay in attempts:
                    if delay > 0: time.sleep(delay)
                    try:
                        res = requests.get(url, timeout=15)
                        if res.ok:
                            zf.writestr(f"{clip_id}.ebp", res.content)
                            break
                    except: pass

        zip_buffer.seek(0)
        zip_data = zip_buffer.read()

        if len(zip_data) < 22:
            print("⚠️ No thumbnails to package.")
            return

        filename = f"{anime_slug}_Ep{ep_num}_thumbnails.zip"

        gd_id = upload_to_gdrive(drive_service, zip_data, filename, ep_folder_id)

        caption = f"#thumbnails #{anime_slug.replace('-', '_')} #ep{ep_num}\n\nTitle: {anime_title}\nThumbnails ZIP"
        tg_id = upload_to_tg(zip_data, filename, caption=caption)

        if gd_id or tg_id:
            backup_data = []
            if gd_id: backup_data.append({"provider": "GDRIVE", "url": f"gd={gd_id}"})
            if tg_id: backup_data.append({"provider": "TELEGRAM", "url": f"tg={tg_id}"})

            try:
                payload = {
                    "anime_id": anime_id,
                    "ep_num": ep_num,
                    "thumbnails_backup": backup_data
                }
                res = requests.post(f"{BACKEND_BASE}/sync/episode-thumbnails-complete", json=payload, headers=HEADERS, timeout=15)
                if res.ok:
                    print(f"✅ Packaged and registered episode thumbnails ZIP.")
                else:
                    print(f"❌ Failed to register thumbnails ZIP: {res.text}")
            except Exception as e:
                print(f"❌ Error registering thumbnails ZIP: {e}")

    try:
        while True:
            # 1. POLL: Get one episode task (like Titan's poll)
            task = poll_episode_task()

            if not task:
                send_heartbeat("Idle - All clips redundant")
                print("😴 No pending syncs. Waiting 60s...")
                time.sleep(60)
                continue

            if task.get('type') == 'cold':
                run_cold_backup_loop(task['anime_slug'], task.get('anime_id'))
                continue

            # 2. FETCH PROGRESS: Get clip-level status (like Titan's /tasks/:id/progress)
            episode_id = task['episode_id']
            anime_slug = task['anime_slug']
            mal_id = task['mal_id']
            ep_num = task['episode_num']
            ep_key = task.get('decryption_key', '')

            print(f"⚡ Episode Assigned: {anime_slug} Ep {ep_num} ({task['synced_clips']}/{task['total_clips']} synced)")

            progress_data = fetch_episode_progress(episode_id)
            if not progress_data:
                print("❌ Failed to fetch episode progress. Retrying in 30s...")
                time.sleep(30)
                continue

            all_clips = progress_data.get('clips', [])
            synced_ids = set(progress_data.get('synced_ids', []))

            # Filter to only un-synced clips (like Titan's PUSHED skip)
            pending_clips = [c for c in all_clips if c['clip_id'] not in synced_ids]
            total_clips = len(all_clips)
            already_synced = len(synced_ids)

            if not pending_clips:
                print(f"✅ Episode {anime_slug} Ep {ep_num} fully synced ({total_clips}/{total_clips})")
                time.sleep(5)
                continue

            print(f"⏭️ Skipping {already_synced} already-synced clips. Processing {len(pending_clips)} remaining...")

            # Ensure GDrive Folder Hierarchy
            root_id = get_or_create_gdrive_folder(drive_service, "AniclipsBackup")
            anime_folder_id = get_or_create_gdrive_folder(drive_service, f"{anime_slug} ({mal_id})", root_id)
            ep_folder_id = get_or_create_gdrive_folder(drive_service, f"Ep_{ep_num}", anime_folder_id)

            # Store the decryption key for the episode
            if ep_key and ep_folder_id:
                key_filename = f"{anime_slug}_({mal_id}-{ep_num})_key.txt"
                upload_to_gdrive(drive_service, ep_key.encode('utf-8'), key_filename, ep_folder_id)
                print(f"🔑 Uploaded episode key: {key_filename}")

            batch_buffer = []  # Accumulate results for batch flush
            completed = 0
            anime_title = task.get('anime_title', anime_slug)

            # Parallel clip execution (using the configured THREAD_COUNT)
            MAX_PARALLEL_CLIPS = min(len(pending_clips), THREAD_COUNT)
            print(f"⚡ Processing {len(pending_clips)} clips in parallel with {MAX_PARALLEL_CLIPS} workers...")

            # Initialize tqdm progress bar
            global active_pbar

            active_pbar = tqdm(
                total=total_clips,
                initial=already_synced,
                desc=f"⚡ Syncing Ep {ep_num}",
                unit="clip",
                leave=True,
                bar_format="{l_bar}{bar}| {n_fmt}/{total_fmt} clips [{elapsed}<{remaining}] {postfix}"
            )

            with ThreadPoolExecutor(max_workers=MAX_PARALLEL_CLIPS) as executor:
                futures = {}
                for clip_data in pending_clips:
                    serial = all_clips.index(clip_data) + 1
                    future = executor.submit(
                        sync_single_clip,
                        clip_data,
                        ep_folder_id,
                        anime_slug,
                        serial,
                        ep_num,
                        anime_title
                    )
                    futures[future] = clip_data

                from concurrent.futures import as_completed
                for future in as_completed(futures):
                    clip_data = futures[future]
                    try:
                        clip_id, sync_results, success = future.result()
                    except Exception as exc:
                        safe_log(f"❌ Clip thread raised exception: {exc}")
                        clip_id = clip_data.get('clip_id')
                        sync_results = None
                        success = False

                    completed += 1
                    progress_pct = int(((already_synced + completed) / total_clips) * 100)
                    status = f"Warm Sync {already_synced + completed}/{total_clips}: {anime_slug} Ep {ep_num}"

                    # Update heartbeat in background
                    send_heartbeat(status, progress_pct)

                    # Update tqdm progress bar
                    active_pbar.update(1)
                    active_pbar.set_postfix_str(f"Last: {clip_id}")

                    if success and sync_results:
                        batch_buffer.append({
                            "clip_id": clip_id,
                            "results": sync_results
                        })

                    if len(batch_buffer) >= BATCH_SIZE:
                        register_batch(batch_buffer)
                        batch_buffer = []

            # Final batch flush for remaining clips in this episode
            if batch_buffer:
                register_batch(batch_buffer)
                batch_buffer = []

            active_pbar.close()
            active_pbar = None

            print(f"🎉 Episode {anime_slug} Ep {ep_num} sync complete!")

            # Package and upload thumbnails
            package_and_upload_thumbnails(
                anime_slug=anime_slug,
                ep_num=ep_num,
                anime_id=task.get('anime_id'),
                all_clips=all_clips,
                drive_service=drive_service,
                ep_folder_id=ep_folder_id,
                anime_title=anime_title
            )

    except KeyboardInterrupt:
        # Colab/Jupyter sends KeyboardInterrupt on cell stop, not SIGINT
        print(f"\n👋 Sync Worker {WORKER_ID} shutting down gracefully...")
        send_heartbeat("OFFLINE", 0)

def upload_giant_zip_to_tg(filepath, caption, max_retries=5):
    """Uploads the giant .anime archive to Telegram (requires Local Bot Server for >50MB)."""
    filename = os.path.basename(filepath)

    global token_counter
    with token_lock:
        start_idx = token_counter % len(TG_BOT_TOKENS) if TG_BOT_TOKENS else 0
        token_counter += 1

    for attempt in range(max_retries):
        if not TG_BOT_TOKENS:
            safe_log("❌ No Telegram Bot Tokens configured.")
            return None, None

        token_idx = (start_idx + attempt) % len(TG_BOT_TOKENS)
        current_token = TG_BOT_TOKENS[token_idx]

        try:
            safe_log(f"🚀 Uploading {filename} to Telegram using token {token_idx+1}/{len(TG_BOT_TOKENS)} (Attempt {attempt+1}/{max_retries})...")
            url = f"{TG_API_URL}/bot{current_token}/sendDocument"

            with open(filepath, 'rb') as f:
                files = {'document': (filename, f)}
                data = {'chat_id': TG_CHAT_ID, 'caption': caption}
                res = requests.post(url, data=data, files=files, timeout=900) # 15 min timeout

                if res.status_code == 429:
                    err_data = res.json()
                    retry_after = err_data.get("parameters", {}).get("retry_after", 10)

                    if len(TG_BOT_TOKENS) > 1 and attempt < len(TG_BOT_TOKENS) - 1:
                        safe_log("⏳ Telegram Rate Limit hit during giant zip upload. Retrying immediately with next token...")
                        continue
                    else:
                        safe_log(f"⏳ Telegram Rate Limit hit on all tokens during giant zip upload. Sleeping for {retry_after}s before retry...")
                        time.sleep(retry_after + 1)
                        continue

                if not res.ok:
                    safe_log(f"❌ Telegram API Error: {res.text}")
                    if len(TG_BOT_TOKENS) > 1 and attempt < len(TG_BOT_TOKENS) - 1:
                        safe_log("⚠️ Request failed. Trying next token...")
                        continue
                    return None, None

                res_data = res.json()
                file_id = res_data.get("result", {}).get("document", {}).get("file_id")
                message_id = res_data.get("result", {}).get("message_id")

                safe_log(f"✅ Successfully uploaded {filename}")
                return file_id, message_id

        except Exception as e:
            safe_log(f"❌ Telegram Upload Failed on attempt {attempt+1}: {e}")
            if attempt < max_retries - 1:
                if len(TG_BOT_TOKENS) > 1 and attempt < len(TG_BOT_TOKENS) - 1:
                    safe_log("⚠️ Exception occurred. Trying next token...")
                    continue
                else:
                    time.sleep(10)

    safe_log(f"❌ Telegram Giant Zip Upload completely failed after {max_retries} attempts.")
    return None, None

def run_cold_backup_loop(anime_slug, anime_id=None):
    """Phase 3: Creates nested .clip -> .ep -> .anime archives and uploads them."""
    print(f"❄️ Initiating Cold Backup for: {anime_slug}")
    send_heartbeat(f"Cold Syncing: {anime_slug}")

    anime_slug_tag = anime_slug.replace('-', '_')

    # 1. Fetch Anime Info
    try:
        anime_res = requests.get(f"{BACKEND_URL}/api/animes/{anime_slug}").json()
        mal_id = anime_res.get('mal_id')
        anime_title = anime_res.get('title', anime_slug)
        cold_backup = anime_res.get('cold_backup', [])
        if not mal_id:
            print("❌ Anime not found!")
            return

        eps_res = requests.get(f"{BACKEND_URL}/api/animes/{anime_slug}/episodes").json()
        episodes = eps_res if isinstance(eps_res, list) else []
    except Exception as e:
        print(f"❌ Failed to fetch anime info: {e}")
        return

    completed_clips = set()
    next_part_num = 1
    if isinstance(cold_backup, list) and len(cold_backup) > 0:
        for part in cold_backup:
            clips_in_part = part.get('clips', [])
            for c_id in clips_in_part:
                completed_clips.add(c_id)
            part_num = part.get('part', 0)
            if part_num >= next_part_num:
                next_part_num = part_num + 1

    print(f"❄️ Existing cold backup has {len(completed_clips)} clips. Resuming backup with Part {next_part_num}...")

    current_part_num = next_part_num
    current_anime_zip_name = f"{anime_slug}_Part{current_part_num}.anime"
    # use allowZip64 for files > 4GB, standard for giant zips
    current_anime_zip = zipfile.ZipFile(current_anime_zip_name, 'w', zipfile.ZIP_DEFLATED, allowZip64=True)

    parts_data = []
    current_episodes = []
    current_clips_in_part = []

    # Upload executor — runs Telegram uploads in background so downloads never pause.
    # max_workers=2 allows one active upload + one queued while downloads continue.
    from concurrent.futures import ThreadPoolExecutor as _TPE, as_completed as _as_completed
    upload_executor = _TPE(max_workers=2)
    upload_futures = []

    def upload_and_register_part(filepath, part_num, episodes_snapshot, clips_snapshot):
        caption = (
            f"#cold #{anime_slug_tag} #part{part_num}\n\n"
            f"Title: {anime_title}\n"
            f"Episodes: {', '.join(map(str, episodes_snapshot))}\n"
            f"Part: {part_num}"
        )
        file_id, msg_id = upload_giant_zip_to_tg(filepath, caption)
        if file_id:
            part_data = {
                "part": part_num,
                "file_id": file_id,
                "message_id": msg_id,
                "episodes": episodes_snapshot,
                "clips": clips_snapshot
            }
            try:
                res = requests.post(
                    f"{BACKEND_BASE}/sync/cold-part-complete",
                    json={"anime_id": anime_id, "part": part_data},
                    headers=HEADERS,
                    timeout=30
                )
                if res.ok:
                    safe_log(f"✅ Part {part_num} uploaded and registered successfully.")
                    if os.path.exists(filepath):
                        os.remove(filepath)
                    return part_data
                else:
                    safe_log(f"❌ Failed to register Part {part_num} on backend: {res.text}")
            except Exception as e:
                safe_log(f"❌ Error registering Part {part_num} on backend: {e}")
        else:
            safe_log(f"❌ Part {part_num} upload completely failed.")

        # Clean up filepath even on failure to avoid local disk clutter
        if os.path.exists(filepath):
            os.remove(filepath)
        return None

    def _submit_upload(zip_name, part_num, episodes_snapshot, clips_snapshot):
        """Submits a Telegram upload to the background executor. Non-blocking."""
        future = upload_executor.submit(upload_and_register_part, zip_name, part_num, episodes_snapshot, clips_snapshot)
        upload_futures.append((future, part_num))
        safe_log(f"🚀 Part {part_num} upload started in background ({zip_name})")

    for ep in episodes:
        ep_num = ep['number']
        ep_id = f"{mal_id}-{ep_num}"
        print(f"📦 Processing Episode {ep_num}...")

        if ep_num not in current_episodes:
            current_episodes.append(ep_num)

        try:
            key_res = requests.get(f"{BACKEND_URL}/api/episodes/{mal_id}/{ep_num}/key").json()
            ep_key = key_res.get('key', '')

            clips_res = requests.get(f"{BACKEND_URL}/api/animes/{anime_slug}/episodes/{ep_num}/clips").json()
            clips = clips_res if isinstance(clips_res, list) else []
        except Exception as e:
            print(f"❌ Failed to fetch episode {ep_num} data: {e}")
            continue

        pending_clips = [c for c in clips if c.get('id') not in completed_clips]
        if not pending_clips:
            print(f"   [Episode {ep_num} already fully backed up. Skipping...]")
            continue

        print(f"   [Found {len(pending_clips)} clips to download] — using {COLD_THREAD_COUNT} parallel threads")

        # Thread-safe byte counter for transfer speed tracking
        _bytes_lock = threading.Lock()
        _bytes_downloaded = [0]  # list wrapper for mutability inside closure

        CHUNK_SIZE = 256 * 1024  # 256 KB chunks — negligible RAM per thread

        def download_clip(clip):
            """Downloads all 4 variants of a single clip, streaming directly to a
            .clip zip file on disk. Never holds the full file in RAM.
            Atomically tracks total bytes downloaded for speed reporting.
            Returns clip_zip_name (str) on success, raises on failure.
            """
            clip_id = clip.get('id', 'unknown')
            clip_zip_name = f"{anime_slug}_({clip_id}).clip"
            with zipfile.ZipFile(clip_zip_name, 'w', zipfile.ZIP_DEFLATED) as clip_zip:
                # Write decryption key (tiny string — fine in memory)
                key_filename = f"{anime_slug}_({ep_id})_key.txt"
                clip_zip.writestr(key_filename, ep_key)
                # Stream-download & write each variant directly into the zip on disk
                for variant in ['hq', 'preview', 'hover', 'thumbnail']:
                    variant_url = clip.get('sources', {}).get(variant)
                    if not variant_url:
                        continue
                    filename = (
                        f"{anime_slug}_({clip_id})_{variant}.bin"
                        if variant != 'thumbnail'
                        else f"{anime_slug}_({clip_id}).ebp"
                    )

                    urls_to_try = build_attempts_list(variant_url, anime_slug, ep_num)

                    download_success = False
                    last_error = None
                    for attempt_idx, (url, attempt_type, delay) in enumerate(urls_to_try):
                        try:
                            if delay > 0:
                                time.sleep(delay)

                            if attempt_type == "adjacent" and attempt_idx > 0 and urls_to_try[attempt_idx-1][1] != "adjacent":
                                safe_log(f"🔍 Variant {variant} for clip {clip_id} not found on primary. Searching adjacent repositories...")

                            with requests.get(url, timeout=60, stream=True) as res:
                                res.raise_for_status()
                                # Accumulate chunks into a ZipFile entry without
                                # holding the entire file in RAM at once
                                with clip_zip.open(filename, 'w', force_zip64=True) as zf_entry:
                                    for chunk in res.iter_content(chunk_size=CHUNK_SIZE):
                                        if chunk:
                                            zf_entry.write(chunk)
                                            with _bytes_lock:
                                                _bytes_downloaded[0] += len(chunk)
                            download_success = True

                            if attempt_type.startswith("override"):
                                pass
                            elif attempt_type.startswith("original"):
                                clear_repo_override(anime_slug, ep_num)
                            elif attempt_type.startswith("adjacent"):
                                set_repo_override(url, anime_slug, ep_num)
                                safe_log(f"✅ Resolved clip {clip_id} ({variant}) via adjacent repo fallback -> {active_repo_override.get(f'{anime_slug}_ep{ep_num}')}")

                            break
                        except Exception as e:
                            last_error = e

                    if not download_success:
                        safe_log(f"❌ Failed variant {variant} for clip {clip_id}: All download attempts failed. Last error: {last_error}")
                        raise Exception(f"All {len(urls_to_try)} URLs failed for {clip_id} ({variant}). Last error: {last_error}")
            return clip_zip_name

        # Progress bar: clip count + live transfer speed
        global active_pbar
        active_pbar = tqdm(
            total=len(pending_clips),
            desc=f"❄️ Cold Ep {ep_num}",
            unit="clip",
            leave=True,
            bar_format="{l_bar}{bar}| {n_fmt}/{total_fmt} clips [{elapsed}<{remaining}] {postfix}"
        )

        clips_done = 0
        clips_failed = 0
        last_bytes = 0
        last_time = time.time()

        with _TPE(max_workers=COLD_THREAD_COUNT) as dl_executor:
            dl_futures = {dl_executor.submit(download_clip, clip): clip for clip in pending_clips}
            for future in _as_completed(dl_futures):
                try:
                    clip_zip_name = future.result()
                except Exception as exc:
                    safe_log(f"❌ Clip download thread raised exception: {exc}")
                    clips_failed += 1
                    active_pbar.update(1)
                    continue

                # File is already on disk — just ingest into the .anime archive
                current_anime_zip.write(clip_zip_name, f"Ep_{ep_num}/{clip_zip_name}")
                os.remove(clip_zip_name)
                clips_done += 1

                # Track clip ID inside current part
                clip = dl_futures[future]
                clip_id = clip.get('id')
                current_clips_in_part.append(clip_id)

                # --- Transfer speed calculation ---
                now = time.time()
                with _bytes_lock:
                    current_bytes = _bytes_downloaded[0]
                elapsed = now - last_time
                speed_bps = (current_bytes - last_bytes) / elapsed if elapsed > 0 else 0
                last_bytes = current_bytes
                last_time = now

                total_mb = current_bytes / (1024 * 1024)
                speed_mb = speed_bps / (1024 * 1024)
                active_pbar.update(1)
                active_pbar.set_postfix_str(
                    f"{total_mb:.1f}MB ↓  |  {speed_mb:.1f} MB/s"
                    + (f"  |  ⚠️ {clips_failed} failed" if clips_failed > 0 else "")
                )

                # Split check — if limit hit, fire upload in background and open a new zip immediately
                if os.path.getsize(current_anime_zip_name) > 2040109465:
                    current_anime_zip.close()
                    _submit_upload(current_anime_zip_name, current_part_num, current_episodes.copy(), current_clips_in_part.copy())
                    current_part_num += 1
                    current_episodes = [ep_num]
                    current_clips_in_part = []
                    current_anime_zip_name = f"{anime_slug}_Part{current_part_num}.anime"
                    current_anime_zip = zipfile.ZipFile(current_anime_zip_name, 'w', zipfile.ZIP_DEFLATED, allowZip64=True)
                    active_pbar.write(f"📂 New archive started: {current_anime_zip_name} (downloads continue uninterrupted)")

        active_pbar.close()
        active_pbar = None
        total_dl_mb = _bytes_downloaded[0] / (1024 * 1024)
        print(f"✅ Ep {ep_num} packed: {clips_done}/{len(clips)} clips | {total_dl_mb:.1f}MB downloaded" + (f" | ⚠️ {clips_failed} failed" if clips_failed > 0 else ""))

    # Submit final archive upload (also non-blocking until we collect results)
    current_anime_zip.close()
    if os.path.getsize(current_anime_zip_name) > 100:
        _submit_upload(current_anime_zip_name, current_part_num, current_episodes.copy(), current_clips_in_part.copy())
    else:
        if os.path.exists(current_anime_zip_name):
            os.remove(current_anime_zip_name)

    # Collect all upload results (wait here — all downloads are done by this point)
    print(f"⏳ Waiting for {len(upload_futures)} pending Telegram upload(s) to finish...")
    for future, part_num in upload_futures:
        try:
            part_data = future.result()
            if part_data:
                parts_data.append(part_data)
        except Exception as e:
            print(f"❌ Part {part_num} upload failed: {e}")

    upload_executor.shutdown(wait=False)

    print("✅ Cold Backup Complete!")
    send_heartbeat(f"Idle - {anime_slug} Cold Synced")

    if anime_id:
        try:
            requests.post(f"{BACKEND_BASE}/sync/cold-complete", json={"anime_id": anime_id}, headers=HEADERS)
            print(f"📢 Notified backend of cold sync completion for anime {anime_id}")
        except Exception as e:
            print(f"❌ Failed to notify backend: {e}")

if __name__ == "__main__":
    # You can call run_cold_backup_loop('anime_slug') manually in another Colab cell!
    run_sync_loop()

