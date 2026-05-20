import sys, os, asyncio
os.chdir('/mnt/f/wsl/TelegramAudiobookDownloader')
sys.path.insert(0, 'src')

# --- mocks BEFORE importing web.app ---
import web.channels as ch

async def fake_latest_audio_message_id(client, entity):
    return 11

class FakeEntity:
    id = -1001626082359
    title = "Test Channel"

async def fake_resolve(client, channel_ref):
    return FakeEntity()

ch.latest_audio_message_id = fake_latest_audio_message_id
ch.resolve_channel_entity = fake_resolve

# --- import deps ---
from web.app import (
    _is_periodic_checks_enabled,
    _load_saved_form,
    _build_settings,
    _start_worker,
    worker_thread,
    DB_PATH,
)
from web.channels import collect_saved_channels_status
from core.db import AppDatabase
from dataclasses import replace

async def main():
    db = AppDatabase(DB_PATH)
    try:
        settings = _build_settings(_load_saved_form(), require_channel=False)
        ok, msg, channels = await collect_saved_channels_status(
            settings=settings,
            db_path=DB_PATH,
            worker_busy=lambda: bool(worker_thread and worker_thread.is_alive()),
            auto_check_interval_seconds=1,
            only_due=False,
            database=db,
        )
        print('collect_saved_channels_status:', ok, msg)
        for item in channels:
            print('Channel:', item.get('channel_ref'),
                  'has_new_audio:', item.get('has_new_audio'),
                  'check_new:', item.get('check_new'),
                  'auto_download:', item.get('auto_download'))
            if item.get('check_new') and item.get('has_new_audio') and item.get('auto_download'):
                run_settings = replace(
                    settings,
                    channel=item['channel_ref'],
                    use_sftp=bool(settings.use_sftp and item.get('auto_sftp')),
                    use_ftps=bool(settings.use_ftps and item.get('auto_ftps')),
                    cleanup_local_after_sftp=bool(item.get('cleanup_local')),
                    cleanup_local_after_ftps=bool(item.get('cleanup_local')),
                )
                started, msg = _start_worker(run_settings, None, live_mode=False, source="auto")
                print('Auto-download started:', started, msg)
                if started:
                    break
    finally:
        db.close()

if __name__ == '__main__':
    asyncio.run(main())
