import copy
import json
import uuid
import zlib
from datetime import datetime, timedelta, timezone
from typing import List, Tuple, Optional, Dict, Any

from boto3.dynamodb.conditions import Attr, Key

import utils.other.hume as hume
from database.dynamodb_client import (
    build_conversation_key,
    build_conversation_sk,
    build_photo_key,
    build_photo_sk,
    build_user_pk,
    build_update_expression,
    coerce_datetime_fields,
    convert_decimals,
    get_table,
    query_by_prefix,
    query_gsi,
    to_epoch_seconds,
    to_iso_datetime,
)
from models.conversation import (
    ConversationPhoto,
    PostProcessingStatus,
    PostProcessingModel,
    ConversationStatus,
    AudioFile,
)
from models.transcript_segment import TranscriptSegment
from utils import encryption
from .helpers import set_data_protection_level, prepare_for_write, prepare_for_read, with_photos
from utils.other.storage import list_audio_chunks

conversations_collection = 'conversations'
conversation_date_fields = ['created_at', 'started_at', 'finished_at', 'updated_at']
table = get_table()


def _ensure_timezone_aware(dt: datetime) -> datetime:
    """
    Ensure a datetime object is timezone-aware.
    If naive, assume UTC timezone.
    """
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt


def _normalize_conversation_item(item: Dict[str, Any]) -> Dict[str, Any]:
    normalized = convert_decimals(item)
    for field in ['pk', 'sk', 'gsi_pk', 'gsi_sk', 'entity_type', 'created_at_ts']:
        normalized.pop(field, None)
    return coerce_datetime_fields(normalized, conversation_date_fields)


def _normalize_photo_item(item: Dict[str, Any]) -> Dict[str, Any]:
    normalized = convert_decimals(item)
    for field in ['pk', 'sk', 'entity_type']:
        normalized.pop(field, None)
    return normalized


def _conversation_index_item(uid: str, conversation_id: str) -> Optional[Dict[str, Any]]:
    response = query_gsi(
        table,
        index_name="gsi_conversation_id",
        pk_value=f"CONV#{conversation_id}",
    )
    items = [item for item in response.get("Items", []) if item.get("pk") == build_user_pk(uid)]
    return items[0] if items else None


def _prepare_datetime_fields(data: Dict[str, Any]) -> Dict[str, Any]:
    for field in conversation_date_fields:
        if field in data:
            iso_value = to_iso_datetime(data.get(field))
            if iso_value:
                data[field] = iso_value
    return data


def _conversation_key_from_id(uid: str, conversation_id: str) -> Optional[Dict[str, str]]:
    item = _conversation_index_item(uid, conversation_id)
    if not item:
        return None
    return {"pk": item["pk"], "sk": item["sk"]}


def _query_conversations(
    uid: str,
    start_date: Optional[datetime] = None,
    end_date: Optional[datetime] = None,
    filter_expression=None,
    scan_forward: bool = False,
    limit: int = 100,
    offset: int = 0,
):
    pk = build_user_pk(uid)
    start_ts = to_epoch_seconds(start_date) if start_date else None
    end_ts = to_epoch_seconds(end_date) if end_date else None
    if start_ts is not None or end_ts is not None:
        if start_ts is None:
            start_ts = 0
        if end_ts is None:
            end_ts = int(datetime.now(timezone.utc).timestamp())
        start_key = build_conversation_sk(start_ts, "")
        end_key = build_conversation_sk(end_ts, "zzz")
        key_expression = Key("pk").eq(pk) & Key("sk").between(start_key, end_key)
        query_kwargs = {
            "KeyConditionExpression": key_expression,
            "ScanIndexForward": scan_forward,
        }
    else:
        query_kwargs = {
            "KeyConditionExpression": Key("pk").eq(pk) & Key("sk").begins_with("CONV#"),
            "ScanIndexForward": scan_forward,
        }

    if filter_expression is not None:
        query_kwargs["FilterExpression"] = filter_expression

    items: List[Dict[str, Any]] = []
    last_key = None
    target_count = limit + offset

    while True:
        if last_key:
            query_kwargs["ExclusiveStartKey"] = last_key
        response = table.query(**query_kwargs)
        items.extend(response.get("Items", []))
        last_key = response.get("LastEvaluatedKey")
        if not last_key or len(items) >= target_count:
            break

    sliced = items[offset : offset + limit]
    return [_normalize_conversation_item(item) for item in sliced]


# *********************************
# ******* ENCRYPTION HELPERS ******
# *********************************


def _decrypt_conversation_data(conversation_data: Dict[str, Any], uid: str) -> Dict[str, Any]:
    data = copy.deepcopy(conversation_data)

    if 'transcript_segments' not in data:
        return data

    if isinstance(data['transcript_segments'], str):
        try:
            decrypted_payload = encryption.decrypt(data['transcript_segments'], uid)
            if data.get('transcript_segments_compressed'):
                compressed_bytes = bytes.fromhex(decrypted_payload)
                decompressed_json = zlib.decompress(compressed_bytes).decode('utf-8')
                data['transcript_segments'] = json.loads(decompressed_json)
            # backward compatibility, will be removed soon
            else:
                data['transcript_segments'] = json.loads(decrypted_payload)
        except (json.JSONDecodeError, TypeError, zlib.error, ValueError) as e:
            print(e, uid)
            data['transcript_segments'] = []
    # backward compatibility, will be removed soon
    elif isinstance(data['transcript_segments'], bytes):
        try:
            compressed_bytes = data['transcript_segments']
            if data.get('transcript_segments_compressed'):
                decompressed_json = zlib.decompress(compressed_bytes).decode('utf-8')
                data['transcript_segments'] = json.loads(decompressed_json)
        except (json.JSONDecodeError, TypeError, zlib.error, ValueError) as e:
            print(e, uid)
            data['transcript_segments'] = []

    return data


def _prepare_conversation_for_write(data: Dict[str, Any], uid: str, level: str) -> Dict[str, Any]:
    data = copy.deepcopy(data)
    if 'transcript_segments' in data and isinstance(data['transcript_segments'], list):
        segments_json = json.dumps(data['transcript_segments'])
        compressed_segments_bytes = zlib.compress(segments_json.encode('utf-8'))
        data['transcript_segments_compressed'] = True

        if level == 'enhanced':
            encrypted_segments = encryption.encrypt(compressed_segments_bytes.hex(), uid)
            data['transcript_segments'] = encrypted_segments
        else:
            data['transcript_segments'] = compressed_segments_bytes
    return data


def _prepare_conversation_for_read(conversation_data: Optional[Dict[str, Any]], uid: str) -> Optional[Dict[str, Any]]:
    if not conversation_data:
        return None

    data = copy.deepcopy(conversation_data)
    level = data.get('data_protection_level')

    if level == 'enhanced':
        return _decrypt_conversation_data(data, uid)

    # Handle standard level with potential compression
    if data.get('transcript_segments_compressed'):
        if 'transcript_segments' in data and isinstance(data['transcript_segments'], bytes):
            try:
                decompressed_json = zlib.decompress(data['transcript_segments']).decode('utf-8')
                data['transcript_segments'] = json.loads(decompressed_json)
            except (json.JSONDecodeError, TypeError, zlib.error) as e:
                print(e)
                pass

    return data


def _prepare_photo_for_write(data: Dict[str, Any], uid: str, level: str) -> Dict[str, Any]:
    data = copy.deepcopy(data)
    data['data_protection_level'] = level
    if level == 'enhanced' and 'base64' in data and isinstance(data['base64'], str):
        data['base64'] = encryption.encrypt(data['base64'], uid)
    return data


def _prepare_photo_for_read(photo_data: Optional[Dict[str, Any]], uid: str) -> Optional[Dict[str, Any]]:
    if not photo_data:
        return None
    data = copy.deepcopy(photo_data)
    level = data.get('data_protection_level')
    if level == 'enhanced' and 'base64' in data and isinstance(data['base64'], str):
        try:
            data['base64'] = encryption.decrypt(data['base64'], uid)
        except Exception:
            # If decryption fails, it might be already decrypted or not encrypted.
            # We can log this, but for now, we'll just pass.
            pass
    return data


@prepare_for_read(decrypt_func=_prepare_photo_for_read)
def get_conversation_photos(uid: str, conversation_id: str):
    pk = build_user_pk(uid)
    response = query_by_prefix(table, pk, build_photo_sk(conversation_id, ""))
    photos = [doc for doc in response.get("Items", [])]
    return [_normalize_photo_item(photo) for photo in photos]


# *****************************
# ********** CRUD *************
# *****************************


@set_data_protection_level(data_arg_name='conversation_data')
@prepare_for_write(data_arg_name='conversation_data', prepare_func=_prepare_conversation_for_write)
def upsert_conversation(uid: str, conversation_data: dict):
    if 'audio_base64_url' in conversation_data:
        del conversation_data['audio_base64_url']
    if 'photos' in conversation_data:
        del conversation_data['photos']

    created_at_ts = to_epoch_seconds(conversation_data.get('created_at')) or int(datetime.now(timezone.utc).timestamp())
    conversation_id = conversation_data['id']
    item = copy.deepcopy(conversation_data)
    item['pk'] = build_user_pk(uid)
    item['sk'] = build_conversation_sk(created_at_ts, conversation_id)
    item['gsi_pk'] = f"CONV#{conversation_id}"
    item['gsi_sk'] = build_user_pk(uid)
    item['entity_type'] = 'conversation'
    item['created_at_ts'] = created_at_ts
    item['created_at'] = to_iso_datetime(conversation_data.get('created_at')) or datetime.now(timezone.utc).isoformat()
    item['started_at'] = to_iso_datetime(conversation_data.get('started_at'))
    item['finished_at'] = to_iso_datetime(conversation_data.get('finished_at'))
    item['updated_at'] = to_iso_datetime(conversation_data.get('updated_at'))
    structured = conversation_data.get('structured', {})
    if isinstance(structured, dict):
        item['structured_category'] = structured.get('category')
    table.put_item(Item=item)
    item.clear()


@prepare_for_read(decrypt_func=_prepare_conversation_for_read)
@with_photos(get_conversation_photos)
def get_conversation(uid, conversation_id):
    item = _conversation_index_item(uid, conversation_id)
    if not item:
        return None
    return _normalize_conversation_item(item)


@prepare_for_read(decrypt_func=_prepare_conversation_for_read)
@with_photos(get_conversation_photos)
def get_conversations(
    uid: str,
    limit: int = 100,
    offset: int = 0,
    include_discarded: bool = False,
    statuses: List[str] = [],
    start_date: Optional[datetime] = None,
    end_date: Optional[datetime] = None,
    categories: Optional[List[str]] = None,
    folder_id: Optional[str] = None,
    starred: Optional[bool] = None,
):
    filter_expression = None
    if not include_discarded:
        filter_expression = Attr('discarded').eq(False)
    if statuses:
        expr = Attr('status').is_in(statuses)
        filter_expression = expr if filter_expression is None else filter_expression & expr
    if categories:
        expr = Attr('structured_category').is_in(categories)
        filter_expression = expr if filter_expression is None else filter_expression & expr
    if folder_id:
        expr = Attr('folder_id').eq(folder_id)
        filter_expression = expr if filter_expression is None else filter_expression & expr
    if starred is not None:
        expr = Attr('starred').eq(starred)
        filter_expression = expr if filter_expression is None else filter_expression & expr

    return _query_conversations(
        uid=uid,
        start_date=start_date,
        end_date=end_date,
        filter_expression=filter_expression,
        scan_forward=False,
        limit=limit,
        offset=offset,
    )


@prepare_for_read(decrypt_func=_prepare_conversation_for_read)
@with_photos(get_conversation_photos)
def get_conversations_without_photos(
    uid: str,
    limit: int = 100,
    offset: int = 0,
    include_discarded: bool = False,
    statuses: List[str] = [],
    start_date: Optional[datetime] = None,
    end_date: Optional[datetime] = None,
    categories: Optional[List[str]] = None,
):
    """
    Same as get_conversations but without loading photos.
    Much faster for bulk operations like Wrapped where photos aren't needed.
    """
    filter_expression = None
    if not include_discarded:
        filter_expression = Attr('discarded').eq(False)
    if statuses:
        expr = Attr('status').is_in(statuses)
        filter_expression = expr if filter_expression is None else filter_expression & expr
    if categories:
        expr = Attr('structured_category').is_in(categories)
        filter_expression = expr if filter_expression is None else filter_expression & expr

    return _query_conversations(
        uid=uid,
        start_date=start_date,
        end_date=end_date,
        filter_expression=filter_expression,
        scan_forward=False,
        limit=limit,
        offset=offset,
    )


def update_conversation(uid: str, conversation_id: str, update_data: dict):
    key = _conversation_key_from_id(uid, conversation_id)
    if not key:
        return

    item = _conversation_index_item(uid, conversation_id)
    doc_level = item.get('data_protection_level', 'standard')
    prepared_data = _prepare_conversation_for_write(update_data, uid, doc_level)
    if 'structured.category' in prepared_data:
        prepared_data['structured_category'] = prepared_data.get('structured.category')
    elif isinstance(prepared_data.get('structured'), dict) and prepared_data['structured'].get('category'):
        prepared_data['structured_category'] = prepared_data['structured']['category']
    prepared_data = _prepare_datetime_fields(prepared_data)
    update_payload = build_update_expression(prepared_data)
    if not update_payload.get("UpdateExpression"):
        return
    table.update_item(Key=key, **update_payload)


def create_audio_files_from_chunks(
    uid: str,
    conversation_id: str,
) -> List[AudioFile]:
    """
    Create audio file records by merging chunks from a conversation.
    Chunks are merged unless there's a gap > 30 seconds between segments.

    Args:
        uid: User ID
        conversation_id: Conversation ID

    Returns:
        List of AudioFile objects
    """
    # Get all chunks for this conversation
    chunks = list_audio_chunks(uid, conversation_id)
    if not chunks:
        return []

    # Group chunks based on 30-second gap rule
    audio_files = []
    current_group = []

    for i, chunk in enumerate(chunks):
        if not current_group:
            current_group.append(chunk)
        else:
            # Check if there's a gap > 30 seconds between chunks
            prev_chunk = current_group[-1]
            time_gap = chunk['timestamp'] - prev_chunk['timestamp']
            if time_gap > 30:
                # Gap detected, finalize current group
                audio_file = _finalize_audio_file_group(uid, conversation_id, current_group, audio_files)
                if audio_file:
                    audio_files.append(audio_file)
                current_group = [chunk]
            else:
                current_group.append(chunk)

    # Finalize last group
    if current_group:
        audio_file = _finalize_audio_file_group(uid, conversation_id, current_group, audio_files)
        if audio_file:
            audio_files.append(audio_file)

    return audio_files


def _finalize_audio_file_group(
    uid: str, conversation_id: str, chunk_group: List[dict], existing_files: List[AudioFile]
) -> Optional[AudioFile]:
    """
    Create an AudioFile record that references chunks (no merging).

    Args:
        uid: User ID
        conversation_id: Conversation ID
        chunk_group: List of chunk dicts to reference
        existing_files: List of existing audio files

    Returns:
        AudioFile object or None if failed
    """
    if not chunk_group:
        return None

    # Generate file ID
    file_id = str(uuid.uuid4())

    # Extract timestamps
    timestamps = [chunk['timestamp'] for chunk in chunk_group]

    # Calculate started_at and duration from timestamps
    started_at = datetime.fromtimestamp(chunk_group[0]['timestamp'], tz=timezone.utc)
    last_chunk_start = datetime.fromtimestamp(chunk_group[-1]['timestamp'], tz=timezone.utc)
    # Add 5 seconds for the last chunk's duration
    duration = (last_chunk_start - started_at).total_seconds() + 5.0

    return AudioFile(
        id=file_id,
        uid=uid,
        conversation_id=conversation_id,
        chunk_timestamps=timestamps,
        provider='gcp',
        started_at=started_at,
        duration=duration,
    )


def update_conversation_title(uid: str, conversation_id: str, title: str):
    key = _conversation_key_from_id(uid, conversation_id)
    if not key:
        return
    update_payload = build_update_expression({'structured.title': title})
    table.update_item(Key=key, **update_payload)


def delete_conversation_photos(uid: str, conversation_id: str) -> int:
    """
    Delete all photos in a conversation's photos subcollection.

    Args:
        uid: User ID
        conversation_id: Conversation ID

    Returns:
        Number of photos deleted
    """
    pk = build_user_pk(uid)
    response = query_by_prefix(table, pk, build_photo_sk(conversation_id, ""))
    items = response.get("Items", [])
    if not items:
        return 0

    deleted_count = 0
    with table.batch_writer() as batch:
        for item in items:
            batch.delete_item(Key={"pk": item["pk"], "sk": item["sk"]})
            deleted_count += 1
    return deleted_count


def delete_conversation(uid, conversation_id):
    """
    Delete a conversation and its photos subcollection.

    Args:
        uid: User ID
        conversation_id: Conversation ID
    """
    # Delete photos subcollection first
    delete_conversation_photos(uid, conversation_id)

    key = _conversation_key_from_id(uid, conversation_id)
    if not key:
        return
    table.delete_item(Key=key)


def update_conversation_merged_data(uid: str, conversation_id: str, merged_data: dict):
    """
    Update a conversation with merged data from multiple conversations.

    This function handles the bulk update of all merged fields and respects
    the conversation's data protection level.

    Args:
        uid: User ID
        conversation_id: Primary conversation ID to update
        merged_data: Dictionary containing all merged fields
    """
    key = _conversation_key_from_id(uid, conversation_id)
    if not key:
        return

    item = _conversation_index_item(uid, conversation_id)
    doc_level = item.get('data_protection_level', 'standard')
    prepared_data = _prepare_conversation_for_write(merged_data, uid, doc_level)
    prepared_data = _prepare_datetime_fields(prepared_data)
    update_payload = build_update_expression(prepared_data)
    if not update_payload.get("UpdateExpression"):
        return
    table.update_item(Key=key, **update_payload)


def delete_conversations_by_source(uid: str, source: str, batch_size: int = 450) -> int:
    """
    Delete all conversations with a specific source.

    Args:
        uid: User ID
        source: Source type (e.g., 'limitless')
        batch_size: Number of documents to delete per batch

    Returns:
        Number of deleted conversations
    """
    pk = build_user_pk(uid)
    total_deleted = 0
    last_key = None

    while True:
        response = query_by_prefix(
            table,
            pk,
            "CONV#",
            limit=batch_size,
            exclusive_start_key=last_key,
            filter_expression=Attr('source').eq(source),
        )
        items = response.get("Items", [])
        if not items:
            break
        with table.batch_writer() as batch:
            for item in items:
                batch.delete_item(Key={"pk": item["pk"], "sk": item["sk"]})
                total_deleted += 1
        last_key = response.get("LastEvaluatedKey")
        if not last_key:
            break

    return total_deleted


@prepare_for_read(decrypt_func=_prepare_conversation_for_read)
@with_photos(get_conversation_photos)
def filter_conversations_by_date(uid, start_date, end_date):
    return _query_conversations(
        uid=uid,
        start_date=start_date,
        end_date=end_date,
        filter_expression=Attr('discarded').eq(False),
        scan_forward=False,
        limit=1000,
        offset=0,
    )


@prepare_for_read(decrypt_func=_prepare_conversation_for_read)
@with_photos(get_conversation_photos)
def get_conversations_by_id(uid, conversation_ids):
    conversations = []
    for conversation_id in conversation_ids:
        item = _conversation_index_item(uid, str(conversation_id))
        if not item:
            continue
        data = _normalize_conversation_item(item)
        if data.get('discarded'):
            continue
        conversations.append(data)
    return conversations


# **************************************
# ********* MIGRATION HELPERS **********
# **************************************


def get_conversations_to_migrate(uid: str, target_level: str) -> List[dict]:
    """
    Finds all conversations that are not at the target protection level by fetching all documents
    and filtering them in memory. This simplifies the code but may be less performant for
    users with a very large number of documents.
    """
    pk = build_user_pk(uid)
    response = query_by_prefix(table, pk, "CONV#")
    to_migrate = []
    for doc in response.get("Items", []):
        doc_data = _normalize_conversation_item(doc)
        if doc_data.get('visibility') in ['public', 'shared']:
            continue

        current_level = doc_data.get('data_protection_level', 'standard')
        if target_level != current_level:
            to_migrate.append({'id': doc_data.get('id'), 'type': 'conversation'})

    return to_migrate


def migrate_conversations_level_batch(uid: str, conversation_ids: List[str], target_level: str):
    """
    Migrates a batch of conversations to the target protection level.
    """
    for conversation_id in conversation_ids:
        key = _conversation_key_from_id(uid, conversation_id)
        if not key:
            continue

        item = _conversation_index_item(uid, conversation_id)
        if not item:
            continue
        conversation_data = _normalize_conversation_item(item)
        current_level = conversation_data.get('data_protection_level', 'standard')

        if current_level == target_level:
            continue

        # Decrypt/decompress the data to get a clean slate.
        plain_data = _prepare_conversation_for_read(conversation_data, uid)

        # Re-prepare the segments for writing with the new level.
        update_payload = {'transcript_segments': plain_data.get('transcript_segments')}
        prepared_payload = _prepare_conversation_for_write(update_payload, uid, target_level)

        update_data = {
            'data_protection_level': target_level,
            'transcript_segments': prepared_payload.get('transcript_segments'),
            'transcript_segments_compressed': prepared_payload.get('transcript_segments_compressed'),
        }
        update_payload = build_update_expression(update_data)
        if update_payload.get("UpdateExpression"):
            table.update_item(Key=key, **update_payload)

        # Now migrate photos for this conversation
        photos = get_conversation_photos(uid, conversation_id)
        if not photos:
            continue

        for photo in photos:
            photo_id = photo.get('id')
            if not photo_id:
                continue
            current_photo_level = photo.get('data_protection_level', 'standard')
            if current_photo_level == target_level:
                continue
            plain_photo_data = _prepare_photo_for_read(photo, uid)
            photo_update_payload = {'data_protection_level': target_level}
            if target_level == 'enhanced':
                photo_update_payload['base64'] = encryption.encrypt(plain_photo_data['base64'], uid)
            else:
                photo_update_payload['base64'] = plain_photo_data['base64']
            photo_key = build_photo_key(uid, conversation_id, photo_id)
            update_payload = build_update_expression(photo_update_payload)
            if update_payload.get("UpdateExpression"):
                table.update_item(Key={"pk": photo_key.partition_key, "sk": photo_key.sort_key}, **update_payload)


# **************************************
# ********** STATUS *************
# **************************************


@prepare_for_read(decrypt_func=_prepare_conversation_for_read)
@with_photos(get_conversation_photos)
def get_in_progress_conversation(uid: str):
    conversations = _query_conversations(
        uid=uid,
        filter_expression=Attr('status').eq('in_progress'),
        scan_forward=False,
        limit=1,
        offset=0,
    )
    return conversations[0] if conversations else None


@prepare_for_read(decrypt_func=_prepare_conversation_for_read)
@with_photos(get_conversation_photos)
def get_in_progress_conversations(uid: str):
    """Get all in-progress conversations for a user, ordered by created_at descending."""
    return _query_conversations(
        uid=uid,
        filter_expression=Attr('status').eq('in_progress'),
        scan_forward=False,
        limit=1000,
        offset=0,
    )


@prepare_for_read(decrypt_func=_prepare_conversation_for_read)
@with_photos(get_conversation_photos)
def get_processing_conversations(uid: str):
    return _query_conversations(
        uid=uid,
        filter_expression=Attr('status').eq('processing'),
        scan_forward=False,
        limit=1000,
        offset=0,
    )


def update_conversation_status(uid: str, conversation_id: str, status: str):
    update_conversation(uid, conversation_id, {'status': status})


def set_conversation_as_discarded(uid: str, conversation_id: str):
    update_conversation(uid, conversation_id, {'discarded': True})


# *********************************
# ********** CALENDAR *************
# *********************************


def update_conversation_events(uid: str, conversation_id: str, events: List[dict]):
    update_conversation(uid, conversation_id, {'structured.events': events})


# *********************************
# ******** ACTION ITEMS ***********
# *********************************


def update_conversation_action_items(uid: str, conversation_id: str, action_items: List[dict]):
    update_conversation(uid, conversation_id, {'structured.action_items': action_items})


def get_action_items(
    uid: str,
    limit: int = 100,
    offset: int = 0,
    include_completed: bool = True,
    start_date: Optional[datetime] = None,
    end_date: Optional[datetime] = None,
):
    """Fetch action items directly from conversations collection"""
    conversations = _query_conversations(
        uid=uid,
        start_date=start_date,
        end_date=end_date,
        filter_expression=Attr('status').eq('completed'),
        scan_forward=False,
        limit=1000,
        offset=0,
    )

    action_items = []
    for conversation in conversations:
        structured = conversation.get('structured', {})
        raw_action_items = structured.get('action_items', [])
        if not raw_action_items:
            continue

        decrypted_data = _prepare_conversation_for_read(conversation, uid)
        conversation_id = decrypted_data['id']
        conversation_title = decrypted_data.get('structured', {}).get('title', 'Untitled')
        conversation_created_at = _ensure_timezone_aware(decrypted_data['created_at'])

        raw_items = decrypted_data.get('structured', {}).get('action_items', [])

        for idx, item in enumerate(raw_items):
            if isinstance(item, dict) and item.get('deleted', False):
                continue

            is_completed = False
            if isinstance(item, dict):
                is_completed = item.get('completed', False)

            if not include_completed and is_completed:
                continue

            created_at = None
            completed_at = None

            if isinstance(item, dict):
                created_at = item.get('created_at')
                completed_at = item.get('completed_at')

            if created_at is not None:
                created_at = _ensure_timezone_aware(created_at)
            if completed_at is not None:
                completed_at = _ensure_timezone_aware(completed_at)

            if created_at is None:
                created_at = conversation_created_at

            if is_completed and completed_at is None:
                completed_at = conversation_created_at

            action_item_data = {
                'id': f"{conversation_id}_{idx}",
                'conversation_id': conversation_id,
                'conversation_title': conversation_title,
                'conversation_created_at': conversation_created_at,
                'index': idx,
                'description': item.get('description', item) if isinstance(item, dict) else item,
                'completed': is_completed,
                'deleted': item.get('deleted', False) if isinstance(item, dict) else False,
                'created_at': created_at,
                'completed_at': completed_at,
            }
            action_items.append(action_item_data)

    action_items.sort(key=lambda x: -x['conversation_created_at'].timestamp())
    start_idx = offset
    end_idx = offset + limit

    return action_items[start_idx:end_idx]


# ******************************
# ********** OTHER *************
# ******************************


def update_conversation_finished_at(uid: str, conversation_id: str, finished_at: datetime):
    update_conversation(uid, conversation_id, {'finished_at': finished_at})


def update_conversation_segments(uid: str, conversation_id: str, segments: List[dict], finished_at: datetime = None):
    item = _conversation_index_item(uid, conversation_id)
    if not item:
        return

    doc_level = item.get('data_protection_level', 'standard')
    update_payload = {'transcript_segments': segments}
    if finished_at:
        update_payload['finished_at'] = finished_at
    prepared_payload = _prepare_conversation_for_write(update_payload, uid, doc_level)
    prepared_payload = _prepare_datetime_fields(prepared_payload)
    update_expression = build_update_expression(prepared_payload)
    if update_expression.get("UpdateExpression"):
        table.update_item(Key={"pk": item["pk"], "sk": item["sk"]}, **update_expression)


# ***********************************
# ********** VISIBILITY *************
# ***********************************


def set_conversation_visibility(uid: str, conversation_id: str, visibility: str):
    update_conversation(uid, conversation_id, {'visibility': visibility})


def set_conversation_starred(uid: str, conversation_id: str, starred: bool):
    update_conversation(uid, conversation_id, {'starred': starred})


def unlock_all_conversations(uid: str):
    """
    Finds all conversations for a user with is_locked: True and updates them to is_locked = False.
    """
    conversations = _query_conversations(
        uid=uid,
        filter_expression=Attr('is_locked').eq(True),
        scan_forward=False,
        limit=1000,
        offset=0,
    )

    for conversation in conversations:
        update_conversation(uid, conversation['id'], {'is_locked': False})
    print(f"Unlocked all conversations for user {uid}")


def get_public_conversations(data: List[Tuple[str, str]]):
    """
    Fetches multiple public conversations sequentially.
    """
    conversations = []
    for uid, conversation_id in data:
        conversation_data = get_conversation(uid=uid, conversation_id=conversation_id)
        if conversation_data and conversation_data.get('visibility') == 'public':
            conversations.append(conversation_data)
    return conversations


# ****************************************
# ********** POSTPROCESSING **************
# ****************************************


def set_postprocessing_status(
    uid: str,
    conversation_id: str,
    status: PostProcessingStatus,
    fail_reason: str = None,
    model: PostProcessingModel = PostProcessingModel.fal_whisperx,
):
    update_conversation(
        uid,
        conversation_id,
        {'postprocessing.status': status, 'postprocessing.model': model, 'postprocessing.fail_reason': fail_reason},
    )


def store_model_segments_result(uid: str, conversation_id: str, model_name: str, segments: List[TranscriptSegment]):
    pk = build_user_pk(uid)
    with table.batch_writer() as batch:
        for segment in segments:
            segment_id = str(uuid.uuid4())
            item = segment.dict()
            start_key = int(segment.start * 1000) if segment.start is not None else 0
            item.update(
                {
                    "pk": pk,
                    "sk": f"CONVMODEL#{conversation_id}#{model_name}#{start_key:010d}#{segment_id}",
                    "entity_type": "conversation_model_segment",
                    "conversation_id": conversation_id,
                    "model_name": model_name,
                    "id": segment_id,
                }
            )
            batch.put_item(Item=item)


def store_model_emotion_predictions_result(
    uid: str, conversation_id: str, model_name: str, predictions: List[hume.HumeJobModelPredictionResponseModel]
):
    now = datetime.now(timezone.utc)
    pk = build_user_pk(uid)
    with table.batch_writer() as batch:
        for prediction in predictions:
            prediction_id = str(uuid.uuid4())
            start_key = int(prediction.time[0] * 1000)
            batch.put_item(
                Item={
                    "pk": pk,
                    "sk": f"CONVMODEL#{conversation_id}#{model_name}#{start_key:010d}#{prediction_id}",
                    "entity_type": "conversation_model_emotion",
                    "conversation_id": conversation_id,
                    "model_name": model_name,
                    "id": prediction_id,
                    "created_at": now.isoformat(),
                    "start": prediction.time[0],
                    "end": prediction.time[1],
                    "emotions": json.dumps(hume.HumePredictionEmotionResponseModel.to_multi_dict(prediction.emotions)),
                }
            )


def get_conversation_transcripts_by_model(uid: str, conversation_id: str):
    pk = build_user_pk(uid)
    result = {}
    for model_name in ['deepgram_streaming', 'soniox_streaming', 'speechmatics_streaming', 'fal_whisperx']:
        response = query_by_prefix(table, pk, f"CONVMODEL#{conversation_id}#{model_name}#")
        items = [convert_decimals(item) for item in response.get("Items", [])]
        for item in items:
            item.pop("pk", None)
            item.pop("sk", None)
            item.pop("entity_type", None)
        result[model_name.replace('_streaming', '')] = list(sorted(items, key=lambda x: x.get('start', 0)))
    return result


# ***********************************
# ********** OPENGLASS **************
# ***********************************


def store_conversation_photos(uid: str, conversation_id: str, photos: List[ConversationPhoto]):
    conversation_snapshot = _conversation_index_item(uid, conversation_id)
    level = 'standard'
    if conversation_snapshot:
        level = conversation_snapshot.get('data_protection_level', 'standard')

    pk = build_user_pk(uid)
    with table.batch_writer() as batch:
        for photo in photos:
            photo_id = photo.id or str(uuid.uuid4())
            data = photo.dict()
            data['id'] = photo_id
            prepared_data = _prepare_photo_for_write(data, uid, level)
            prepared_data.update(
                {
                    "pk": pk,
                    "sk": build_photo_sk(conversation_id, photo_id),
                    "entity_type": "conversation_photo",
                    "conversation_id": conversation_id,
                }
            )
            batch.put_item(Item=prepared_data)


# ********************************
# ********** SYNCING *************
# ********************************


@prepare_for_read(decrypt_func=_prepare_conversation_for_read)
@with_photos(get_conversation_photos)
def get_closest_conversation_to_timestamps(uid: str, start_timestamp: int, end_timestamp: int) -> Optional[dict]:
    start_threshold = datetime.fromtimestamp(start_timestamp, tz=timezone.utc) - timedelta(minutes=2)
    end_threshold = datetime.fromtimestamp(end_timestamp, tz=timezone.utc) + timedelta(minutes=2)

    conversations = _query_conversations(
        uid=uid,
        start_date=start_threshold,
        end_date=end_threshold,
        filter_expression=Attr('finished_at').gte(start_threshold.isoformat())
        & Attr('started_at').lte(end_threshold.isoformat()),
        scan_forward=False,
        limit=200,
        offset=0,
    )
    print('get_closest_conversation_to_timestamps len(conversations)', len(conversations))
    if not conversations:
        return None

    print('get_closest_conversation_to_timestamps found:')
    for conversation in conversations:
        print('-', conversation['id'], conversation.get('started_at'), conversation.get('finished_at'))

    closest_conversation = None
    min_diff = float('inf')
    for conversation in conversations:
        conversation_start_timestamp = conversation['started_at'].timestamp()
        conversation_end_timestamp = conversation['finished_at'].timestamp()
        diff1 = abs(conversation_start_timestamp - start_timestamp)
        diff2 = abs(conversation_end_timestamp - end_timestamp)
        if diff1 < min_diff or diff2 < min_diff:
            min_diff = min(diff1, diff2)
            closest_conversation = conversation

    if closest_conversation:
        print('get_closest_conversation_to_timestamps closest_conversation:', closest_conversation['id'])
    return closest_conversation


@prepare_for_read(decrypt_func=_prepare_conversation_for_read)
@with_photos(get_conversation_photos)
def get_last_completed_conversation(uid: str) -> Optional[dict]:
    conversations = _query_conversations(
        uid=uid,
        filter_expression=Attr('status').eq(ConversationStatus.completed),
        scan_forward=False,
        limit=1,
        offset=0,
    )
    return conversations[0] if conversations else None
