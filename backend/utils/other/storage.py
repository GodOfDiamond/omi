import datetime
import io
import os
import wave
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import List

import boto3
from botocore.exceptions import ClientError

from database.redis_db import cache_signed_url, get_cached_signed_url

s3_client = boto3.client("s3", region_name=os.getenv("AWS_REGION"))
storage_client = s3_client

speech_profiles_bucket = os.getenv('BUCKET_SPEECH_PROFILES')
postprocessing_audio_bucket = os.getenv('BUCKET_POSTPROCESSING')
memories_recordings_bucket = os.getenv('BUCKET_MEMORIES_RECORDINGS')
private_cloud_sync_bucket = os.getenv('BUCKET_PRIVATE_CLOUD_SYNC', 'omi-private-cloud-sync')
syncing_local_bucket = os.getenv('BUCKET_TEMPORAL_SYNC_LOCAL')
omi_apps_bucket = os.getenv('BUCKET_PLUGINS_LOGOS')
app_thumbnails_bucket = os.getenv('BUCKET_APP_THUMBNAILS')
chat_files_bucket = os.getenv('BUCKET_CHAT_FILES')
desktop_updates_bucket = os.getenv('BUCKET_DESKTOP_UPDATES')


def _s3_key_exists(bucket: str, key: str) -> bool:
    try:
        s3_client.head_object(Bucket=bucket, Key=key)
        return True
    except ClientError as exc:
        if exc.response["ResponseMetadata"]["HTTPStatusCode"] == 404:
            return False
        raise


def _get_signed_url(bucket: str, key: str, minutes: int) -> str:
    cache_key = f"{bucket}:{key}:{minutes}"
    cached = get_cached_signed_url(cache_key)
    if cached:
        return cached
    url = s3_client.generate_presigned_url(
        "get_object",
        Params={"Bucket": bucket, "Key": key},
        ExpiresIn=minutes * 60,
    )
    cache_signed_url(cache_key, url, minutes * 60)
    return url


def _get_upload_signed_url(bucket: str, key: str, minutes: int) -> str:
    return s3_client.generate_presigned_url(
        "put_object",
        Params={"Bucket": bucket, "Key": key},
        ExpiresIn=minutes * 60,
    )


def _list_keys(bucket: str, prefix: str) -> List[str]:
    paginator = s3_client.get_paginator("list_objects_v2")
    keys = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for item in page.get("Contents", []):
            keys.append(item["Key"])
    return keys


# *******************************************
# ************* SPEECH PROFILE **************
# *******************************************
def upload_profile_audio(file_path: str, uid: str):
    path = f'{uid}/speech_profile.wav'
    s3_client.upload_file(file_path, speech_profiles_bucket, path)
    return f'https://{speech_profiles_bucket}.s3.amazonaws.com/{path}'


def get_user_has_speech_profile(uid: str, max_age_days: int = None) -> bool:
    key = f'{uid}/speech_profile.wav'
    if not _s3_key_exists(speech_profiles_bucket, key):
        return False

    if max_age_days is not None:
        response = s3_client.head_object(Bucket=speech_profiles_bucket, Key=key)
        last_modified = response.get("LastModified")
        if last_modified:
            age = datetime.datetime.now(datetime.timezone.utc) - last_modified
            if age.days > max_age_days:
                return False

    return True


def get_profile_audio_if_exists(uid: str, download: bool = True) -> str:
    path = f'{uid}/speech_profile.wav'
    if _s3_key_exists(speech_profiles_bucket, path):
        if download:
            file_path = f'_temp/{uid}_speech_profile.wav'
            s3_client.download_file(speech_profiles_bucket, path, file_path)
            return file_path
        return _get_signed_url(speech_profiles_bucket, path, 60)

    return None


def upload_additional_profile_audio(file_path: str, uid: str) -> None:
    path = f'{uid}/additional_profile_recordings/{file_path.split("/")[-1]}'
    s3_client.upload_file(file_path, speech_profiles_bucket, path)


def delete_additional_profile_audio(uid: str, file_name: str) -> None:
    key = f'{uid}/additional_profile_recordings/{file_name}'
    if _s3_key_exists(speech_profiles_bucket, key):
        print('delete_additional_profile_audio deleting', file_name)
        s3_client.delete_object(Bucket=speech_profiles_bucket, Key=key)


def get_additional_profile_recordings(uid: str, download: bool = False) -> List[str]:
    keys = _list_keys(speech_profiles_bucket, f'{uid}/additional_profile_recordings/')
    if download:
        paths = []
        for key in keys:
            file_path = f'_temp/{uid}_{key.split("/")[-1]}'
            s3_client.download_file(speech_profiles_bucket, key, file_path)
            paths.append(file_path)
        return paths

    return [_get_signed_url(speech_profiles_bucket, key, 60) for key in keys]


# ********************************************
# ************* PEOPLE PROFILES **************
# ********************************************


def upload_user_person_speech_sample(file_path: str, uid: str, person_id: str) -> None:
    path = f'{uid}/people_profiles/{person_id}/{file_path.split("/")[-1]}'
    s3_client.upload_file(file_path, speech_profiles_bucket, path)


def delete_user_person_speech_sample(uid: str, person_id: str, file_name: str) -> None:
    key = f'{uid}/people_profiles/{person_id}/{file_name}'
    if _s3_key_exists(speech_profiles_bucket, key):
        s3_client.delete_object(Bucket=speech_profiles_bucket, Key=key)


def delete_speech_sample_for_people(uid: str, file_name: str) -> None:
    keys = _list_keys(speech_profiles_bucket, f'{uid}/people_profiles/')
    for key in keys:
        if file_name in key:
            print('delete_speech_sample_for_people deleting', key)
            s3_client.delete_object(Bucket=speech_profiles_bucket, Key=key)


def delete_user_person_speech_samples(uid: str, person_id: str) -> None:
    keys = _list_keys(speech_profiles_bucket, f'{uid}/people_profiles/{person_id}/')
    for key in keys:
        s3_client.delete_object(Bucket=speech_profiles_bucket, Key=key)


def upload_person_speech_sample_from_bytes(
    audio_bytes: bytes,
    uid: str,
    person_id: str,
    sample_rate: int = 16000,
) -> str:
    """Upload PCM audio bytes as WAV speech sample. Returns S3 path."""
    import uuid as uuid_module

    wav_buffer = io.BytesIO()
    with wave.open(wav_buffer, 'wb') as wav_file:
        wav_file.setnchannels(1)
        wav_file.setsampwidth(2)
        wav_file.setframerate(sample_rate)
        wav_file.writeframes(audio_bytes)

    filename = f"{uuid_module.uuid4()}.wav"
    path = f'{uid}/people_profiles/{person_id}/{filename}'
    s3_client.put_object(Bucket=speech_profiles_bucket, Key=path, Body=wav_buffer.getvalue(), ContentType='audio/wav')
    del audio_bytes

    return path


def get_user_people_ids(uid: str) -> List[str]:
    keys = _list_keys(speech_profiles_bucket, f'{uid}/people_profiles/')
    return [key.split("/")[-2] for key in keys]


def get_user_person_speech_samples(uid: str, person_id: str, download: bool = False) -> List[str]:
    keys = _list_keys(speech_profiles_bucket, f'{uid}/people_profiles/{person_id}/')
    if download:
        paths = []
        for key in keys:
            file_path = f'_temp/{uid}_person_{key.split("/")[-1]}'
            s3_client.download_file(speech_profiles_bucket, key, file_path)
            paths.append(file_path)
        return paths

    return [_get_signed_url(speech_profiles_bucket, key, 60) for key in keys]


def get_speech_sample_signed_urls(paths: List[str]) -> List[str]:
    """
    Generate signed URLs for speech samples given their S3 paths.
    """
    if not paths:
        return []
    return [_get_signed_url(speech_profiles_bucket, path, 60) for path in paths]


def upload_postprocessing_audio(file_path: str):
    s3_client.upload_file(file_path, postprocessing_audio_bucket, file_path)
    return f'https://{postprocessing_audio_bucket}.s3.amazonaws.com/{file_path}'


def delete_postprocessing_audio(file_path: str):
    s3_client.delete_object(Bucket=postprocessing_audio_bucket, Key=file_path)


def upload_sdcard_audio(file_path: str):
    key = f"sdcard/{file_path}"
    s3_client.upload_file(file_path, postprocessing_audio_bucket, key)
    return f'https://{postprocessing_audio_bucket}.s3.amazonaws.com/{key}'


def download_postprocessing_audio(file_path: str, destination_file_path: str):
    s3_client.download_file(postprocessing_audio_bucket, file_path, destination_file_path)


def upload_conversation_recording(file_path: str, uid: str, conversation_id: str):
    path = f'{uid}/{conversation_id}/{file_path.split("/")[-1]}'
    s3_client.upload_file(file_path, memories_recordings_bucket, path)
    return f'https://{memories_recordings_bucket}.s3.amazonaws.com/{path}'


def get_conversation_recording_if_exists(uid: str, memory_id: str) -> str:
    prefix = f'{uid}/{memory_id}/'
    keys = _list_keys(memories_recordings_bucket, prefix)
    if not keys:
        return None
    return _get_signed_url(memories_recordings_bucket, keys[0], 60)


def delete_all_conversation_recordings(uid: str):
    keys = _list_keys(memories_recordings_bucket, f'{uid}/')
    for key in keys:
        s3_client.delete_object(Bucket=memories_recordings_bucket, Key=key)


def get_syncing_file_temporal_url(file_path: str):
    return f'https://{syncing_local_bucket}.s3.amazonaws.com/{file_path}'


def get_syncing_file_temporal_signed_url(file_path: str):
    return _get_signed_url(syncing_local_bucket, file_path, 60)


def delete_syncing_temporal_file(file_path: str):
    s3_client.delete_object(Bucket=syncing_local_bucket, Key=file_path)


def upload_audio_chunk(chunk_data: bytes, uid: str, conversation_id: str, timestamp: float) -> str:
    key = f"{uid}/{conversation_id}/{timestamp}.pcm"
    s3_client.put_object(Bucket=private_cloud_sync_bucket, Key=key, Body=chunk_data)
    del chunk_data
    return key


def delete_audio_chunks(uid: str, conversation_id: str, timestamps: List[float]) -> None:
    if not timestamps:
        return
    objects = [{"Key": f"{uid}/{conversation_id}/{timestamp}.pcm"} for timestamp in timestamps]
    s3_client.delete_objects(Bucket=private_cloud_sync_bucket, Delete={"Objects": objects})


def list_audio_chunks(uid: str, conversation_id: str) -> List[dict]:
    prefix = f"{uid}/{conversation_id}/"
    keys = _list_keys(private_cloud_sync_bucket, prefix)
    chunks = []
    for key in keys:
        filename = key.split("/")[-1]
        if not filename.endswith(".pcm"):
            continue
        timestamp_str = filename.replace(".pcm", "")
        try:
            timestamp = float(timestamp_str)
        except ValueError:
            continue
        chunks.append({"path": key, "timestamp": timestamp})
    chunks.sort(key=lambda x: x["timestamp"])
    return chunks


def delete_conversation_audio_files(uid: str, conversation_id: str) -> None:
    keys = _list_keys(private_cloud_sync_bucket, f"{uid}/{conversation_id}/")
    if not keys:
        return
    objects = [{"Key": key} for key in keys]
    s3_client.delete_objects(Bucket=private_cloud_sync_bucket, Delete={"Objects": objects})


def download_audio_chunks_and_merge(
    uid: str,
    conversation_id: str,
    audio_file_id: str,
    audio_chunks: List[dict],
    sample_rate: int = 16000,
):
    merged_path = get_cached_merged_audio_path(uid, conversation_id, audio_file_id)
    if os.path.exists(merged_path):
        return merged_path

    pcm_data = io.BytesIO()
    for chunk in audio_chunks:
        obj = s3_client.get_object(Bucket=private_cloud_sync_bucket, Key=chunk['path'])
        data = obj["Body"].read()
        pcm_data.write(data)
        del data

    wav_bytes = _pcm_to_wav(pcm_data.getvalue(), sample_rate)
    with open(merged_path, "wb") as f:
        f.write(wav_bytes)
    del wav_bytes
    pcm_data.close()
    return merged_path


def get_cached_merged_audio_path(uid: str, conversation_id: str, audio_file_id: str) -> str:
    os.makedirs('_temp/merged_audio', exist_ok=True)
    return f'_temp/merged_audio/{uid}_{conversation_id}_{audio_file_id}.wav'


def get_or_create_merged_audio(
    uid: str,
    conversation_id: str,
    audio_file_id: str,
    audio_chunks: List[dict],
    sample_rate: int = 16000,
):
    if not audio_chunks:
        return None
    return download_audio_chunks_and_merge(uid, conversation_id, audio_file_id, audio_chunks, sample_rate)


def get_merged_audio_signed_url(uid: str, conversation_id: str, audio_file_id: str) -> str | None:
    merged_path = get_cached_merged_audio_path(uid, conversation_id, audio_file_id)
    if not os.path.exists(merged_path):
        return None
    key = f"merged_audio/{uid}/{conversation_id}/{audio_file_id}.wav"
    s3_client.upload_file(merged_path, private_cloud_sync_bucket, key)
    return _get_signed_url(private_cloud_sync_bucket, key, 60)


def delete_cached_merged_audio(uid: str, conversation_id: str) -> None:
    folder = '_temp/merged_audio'
    if not os.path.exists(folder):
        return
    for filename in os.listdir(folder):
        if filename.startswith(f"{uid}_{conversation_id}_"):
            os.remove(os.path.join(folder, filename))


def _pcm_to_wav(pcm_data: bytes, sample_rate: int = 16000, channels: int = 1) -> bytes:
    wav_buffer = io.BytesIO()
    with wave.open(wav_buffer, 'wb') as wav_file:
        wav_file.setnchannels(channels)
        wav_file.setsampwidth(2)
        wav_file.setframerate(sample_rate)
        wav_file.writeframes(pcm_data)
    return wav_buffer.getvalue()


def precache_conversation_audio(
    uid: str,
    conversation_id: str,
    audio_files: List[dict],
    sample_rate: int = 16000,
):
    audio_chunks = list_audio_chunks(uid, conversation_id)
    if not audio_chunks:
        return

    def _precache(audio_file):
        audio_file_id = audio_file['id']
        timestamps = audio_file.get('chunk_timestamps', [])
        chunk_list = [chunk for chunk in audio_chunks if chunk['timestamp'] in timestamps]
        if not chunk_list:
            return None
        return download_audio_chunks_and_merge(uid, conversation_id, audio_file_id, chunk_list, sample_rate)

    with ThreadPoolExecutor(max_workers=4) as executor:
        futures = [executor.submit(_precache, audio_file) for audio_file in audio_files]
        for future in as_completed(futures):
            future.result()


def download_blob_bytes(bucket_name: str, path: str) -> bytes:
    obj = s3_client.get_object(Bucket=bucket_name, Key=path)
    data = obj["Body"].read()
    return data


def delete_blob(bucket_name: str, path: str) -> bool:
    try:
        s3_client.delete_object(Bucket=bucket_name, Key=path)
        return True
    except ClientError:
        return False


def download_speech_profile_bytes(path: str) -> bytes:
    return download_blob_bytes(speech_profiles_bucket, path)


def delete_speech_profile_blob(path: str) -> bool:
    return delete_blob(speech_profiles_bucket, path)


def upload_app_logo(file_path: str, app_id: str):
    path = f'{app_id}/{file_path.split("/")[-1]}'
    s3_client.upload_file(file_path, omi_apps_bucket, path)
    return f'https://{omi_apps_bucket}.s3.amazonaws.com/{path}'


def delete_app_logo(img_url: str):
    path = img_url.split(f'https://{omi_apps_bucket}.s3.amazonaws.com/')[1]
    s3_client.delete_object(Bucket=omi_apps_bucket, Key=path)


def upload_app_thumbnail(file_path: str, thumbnail_id: str) -> str:
    path = f'{thumbnail_id}/{file_path.split("/")[-1]}'
    s3_client.upload_file(file_path, app_thumbnails_bucket, path)
    public_url = f'https://{app_thumbnails_bucket}.s3.amazonaws.com/{path}'
    return public_url


def get_app_thumbnail_url(thumbnail_id: str) -> str:
    return f'https://{app_thumbnails_bucket}.s3.amazonaws.com/{thumbnail_id}'


def upload_multi_chat_files(files_name: List[str], uid: str) -> dict:
    """
    Upload multiple chat files and return a dict of file names to URLs.
    """
    dict_files = {}
    for name in files_name:
        path = f'{uid}/{name}'
        dict_files[name] = _get_upload_signed_url(chat_files_bucket, path, 60)
    return dict_files


def get_desktop_update_signed_url(blob_path: str, expiration_hours: int = 1) -> str:
    return _get_signed_url(desktop_updates_bucket, blob_path, expiration_hours * 60)
