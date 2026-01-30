import copy
import uuid
from datetime import datetime, timezone
from typing import Optional, List, Dict, Any


from database import conversations as conversations_db
from database.dynamodb_client import (
    build_message_sk,
    build_user_pk,
    build_update_expression,
    coerce_datetime_fields,
    convert_decimals,
    get_table,
    query_by_prefix,
    query_gsi_custom,
    to_epoch_seconds,
    to_iso_datetime,
)
from models.chat import Message
from utils import encryption
from .helpers import set_data_protection_level, prepare_for_write, prepare_for_read

table = get_table()
message_date_fields = ['created_at', 'updated_at']


def _normalize_message_item(item: Dict[str, Any]) -> Dict[str, Any]:
    normalized = convert_decimals(item)
    for field in ['pk', 'sk', 'entity_type', 'gsi_message_pk', 'gsi_message_sk', 'created_at_ts']:
        normalized.pop(field, None)
    return coerce_datetime_fields(normalized, message_date_fields)


def _build_file_sk(created_at_ts: int, file_id: str) -> str:
    return f"FILE#{created_at_ts:010d}#{file_id}"


def _normalize_file_item(item: Dict[str, Any]) -> Dict[str, Any]:
    normalized = convert_decimals(item)
    for field in ['pk', 'sk', 'entity_type', 'gsi_file_pk', 'gsi_file_sk', 'created_at_ts']:
        normalized.pop(field, None)
    return coerce_datetime_fields(normalized, message_date_fields)


# *********************************
# ******* ENCRYPTION HELPERS ******
# *********************************


def _encrypt_chat_data(chat_data: Dict[str, Any], uid: str) -> Dict[str, Any]:
    data = copy.deepcopy(chat_data)

    if 'text' in data and isinstance(data['text'], str):
        data['text'] = encryption.encrypt(data['text'], uid)
    return data


def _decrypt_chat_data(chat_data: Dict[str, Any], uid: str) -> Dict[str, Any]:
    data = copy.deepcopy(chat_data)

    if 'text' in data and isinstance(data['text'], str):
        try:
            data['text'] = encryption.decrypt(data['text'], uid)
        except Exception:
            pass

    return data


def _prepare_data_for_write(data: Dict[str, Any], uid: str, level: str) -> Dict[str, Any]:
    if level == 'enhanced':
        return _encrypt_chat_data(data, uid)
    return data


def _prepare_message_for_read(message_data: Optional[Dict[str, Any]], uid: str) -> Optional[Dict[str, Any]]:
    if not message_data:
        return None

    level = message_data.get('data_protection_level')
    if level == 'enhanced':
        return _decrypt_chat_data(message_data, uid)

    return message_data


# *****************************
# ********** CRUD *************
# *****************************


@set_data_protection_level(data_arg_name='message_data')
@prepare_for_write(data_arg_name='message_data', prepare_func=_prepare_data_for_write)
def add_message(uid: str, message_data: dict):
    del message_data['memories']
    created_at_ts = to_epoch_seconds(message_data.get('created_at')) or int(datetime.now(timezone.utc).timestamp())
    item = copy.deepcopy(message_data)
    item['pk'] = build_user_pk(uid)
    item['sk'] = build_message_sk(created_at_ts, message_data['id'])
    item['entity_type'] = 'chat_message'
    item['created_at_ts'] = created_at_ts
    item['created_at'] = to_iso_datetime(message_data.get('created_at')) or datetime.now(timezone.utc).isoformat()
    item['gsi_message_pk'] = f"MSG#{message_data['id']}"
    item['gsi_message_sk'] = build_user_pk(uid)
    table.put_item(Item=item)
    item.clear()
    return message_data


def add_app_message(text: str, app_id: str, uid: str, conversation_id: Optional[str] = None) -> Message:
    ai_message = Message(
        id=str(uuid.uuid4()),
        text=text,
        created_at=datetime.now(timezone.utc),
        sender='ai',
        app_id=app_id,
        from_external_integration=False,
        type='text',
        memories_id=[conversation_id] if conversation_id else [],
    )
    add_message(uid, ai_message.dict())
    return ai_message


def add_summary_message(text: str, uid: str) -> Message:
    ai_message = Message(
        id=str(uuid.uuid4()),
        text=text,
        created_at=datetime.now(timezone.utc),
        sender='ai',
        app_id=None,
        from_external_integration=False,
        type='day_summary',
        memories_id=[],
    )
    add_message(uid, ai_message.dict())
    return ai_message


@prepare_for_read(decrypt_func=_prepare_message_for_read)
def get_app_messages(uid: str, app_id: str, limit: int = 20, offset: int = 0, include_conversations: bool = False):
    pk = build_user_pk(uid)
    response = query_by_prefix(table, pk, "MSG#", scan_forward=False)
    messages = []
    conversations_id = set()

    for item in response.get("Items", []):
        message = _normalize_message_item(item)
        if message.get('plugin_id') != app_id:
            continue
        if message.get('reported') is True:
            continue
        messages.append(message)
        conversations_id.update(message.get('memories_id', []))

    messages = messages[offset : offset + limit]

    if not include_conversations:
        return messages

    conversations = {
        conversation["id"]: conversation
        for conversation in conversations_db.get_conversations_by_id(uid, list(conversations_id))
    }

    for message in messages:
        message['memories'] = [
            conversations[conversation_id]
            for conversation_id in message.get('memories_id', [])
            if conversation_id in conversations
        ]

    return messages


@prepare_for_read(decrypt_func=_prepare_message_for_read)
def get_messages(
    uid: str,
    limit: int = 20,
    offset: int = 0,
    include_conversations: bool = False,
    app_id: Optional[str] = None,
    chat_session_id: Optional[str] = None,
):
    print('get_messages', uid, limit, offset, app_id, include_conversations)
    pk = build_user_pk(uid)
    response = query_by_prefix(table, pk, "MSG#", scan_forward=False)

    messages = []
    conversations_id = set()
    files_id = set()

    for item in response.get("Items", []):
        message = _normalize_message_item(item)
        if app_id is not None and message.get('plugin_id') != app_id:
            continue
        if chat_session_id and message.get('chat_session_id') != chat_session_id:
            continue
        if message.get('reported') is True:
            continue
        messages.append(message)
        conversations_id.update(message.get('memories_id', []))
        files_id.update(message.get('files_id', []))

    messages = messages[offset : offset + limit]

    if not include_conversations:
        return messages

    conversations = {
        conversation["id"]: conversation
        for conversation in conversations_db.get_conversations_by_id(uid, list(conversations_id))
    }

    for message in messages:
        message['memories'] = [
            conversations[conversation_id]
            for conversation_id in message.get('memories_id', [])
            if conversation_id in conversations
        ]

    files = {}
    for file_id in files_id:
        response = query_gsi_custom(
            table,
            index_name="gsi_file_id",
            pk_attr="gsi_file_pk",
            pk_value=f"FILE#{file_id}",
        )
        items = response.get("Items", [])
        if items:
            files[file_id] = _normalize_file_item(items[0])

    for message in messages:
        message['files'] = [files[file_id] for file_id in message.get('files_id', []) if file_id in files]

    return messages


def get_message(uid: str, message_id: str) -> tuple[Message, str] | None:
    response = query_gsi_custom(
        table,
        index_name="gsi_message_id",
        pk_attr="gsi_message_pk",
        pk_value=f"MSG#{message_id}",
    )
    items = response.get("Items", [])
    if not items:
        return None

    message_data = _normalize_message_item(items[0])
    if not message_data:
        return None

    decrypted_data = _prepare_message_for_read(message_data, uid)
    message = Message(**decrypted_data)

    return message, items[0]["sk"]


def report_message(uid: str, msg_doc_id: str):
    key = {"pk": build_user_pk(uid), "sk": msg_doc_id}
    try:
        update_payload = build_update_expression({'reported': True})
        table.update_item(Key=key, **update_payload)
        return {"message": "Message reported"}
    except Exception as e:
        print("Update failed:", e)
        return {"message": f"Update failed: {e}"}


def update_message_rating(uid: str, message_id: str, rating: int | None):
    """
    Update the rating on a message document.

    Args:
        uid: User ID
        message_id: Message ID (not doc ID)
        rating: Rating value (1 = thumbs up, -1 = thumbs down, None = no rating)
    """
    response = query_gsi_custom(
        table,
        index_name="gsi_message_id",
        pk_attr="gsi_message_pk",
        pk_value=f"MSG#{message_id}",
    )
    items = response.get("Items", [])
    if not items:
        print(f"⚠️ Message {message_id} not found for user {uid}")
        return False

    try:
        update_payload = build_update_expression({'rating': rating})
        table.update_item(Key={"pk": items[0]["pk"], "sk": items[0]["sk"]}, **update_payload)
        print(f"✅ Updated message {message_id} rating to {rating}")
        return True
    except Exception as e:
        print(f"❌ Failed to update message rating: {e}")
        return False


def batch_delete_messages(
    parent_doc_ref, batch_size=450, app_id: Optional[str] = None, chat_session_id: Optional[str] = None
):
    pk = parent_doc_ref
    response = query_by_prefix(table, pk, "MSG#")
    items = response.get("Items", [])
    if not items:
        return

    with table.batch_writer() as batch:
        for item in items:
            message = _normalize_message_item(item)
            if app_id and message.get('plugin_id') != app_id:
                continue
            if chat_session_id and message.get('chat_session_id') != chat_session_id:
                continue
            batch.delete_item(Key={"pk": item["pk"], "sk": item["sk"]})


def clear_chat(uid: str, app_id: Optional[str] = None, chat_session_id: Optional[str] = None):
    try:
        pk = build_user_pk(uid)
        print(f"Deleting messages for user: {uid}")
        batch_delete_messages(pk, app_id=app_id, chat_session_id=chat_session_id)
        return None
    except Exception as e:
        return {"message": str(e)}


def add_multi_files(uid: str, files_data: list):
    pk = build_user_pk(uid)
    with table.batch_writer() as batch:
        for file_data in files_data:
            created_at_ts = to_epoch_seconds(file_data.get('created_at')) or int(datetime.now(timezone.utc).timestamp())
            item = copy.deepcopy(file_data)
            item['pk'] = pk
            item['sk'] = _build_file_sk(created_at_ts, file_data['id'])
            item['entity_type'] = 'chat_file'
            item['created_at_ts'] = created_at_ts
            item['created_at'] = to_iso_datetime(file_data.get('created_at')) or datetime.now(timezone.utc).isoformat()
            item['gsi_file_pk'] = f"FILE#{file_data['id']}"
            item['gsi_file_sk'] = pk
            batch.put_item(Item=item)


def get_chat_files(uid: str, files_id: List[str] = []):
    pk = build_user_pk(uid)
    if len(files_id) == 0:
        response = query_by_prefix(table, pk, "FILE#", scan_forward=False)
        return [_normalize_file_item(item) for item in response.get("Items", [])]

    results = []
    for file_id in files_id:
        response = query_gsi_custom(
            table,
            index_name="gsi_file_id",
            pk_attr="gsi_file_pk",
            pk_value=f"FILE#{file_id}",
        )
        items = response.get("Items", [])
        if items:
            results.append(_normalize_file_item(items[0]))

    return results


def get_chat_files_desc(uid: str, files_id: List[str] = [], limit: int = 10):
    """Get the most recent chat files ordered by created_at descending, optionally filtered by file IDs"""
    files = get_chat_files(uid, files_id)
    files.sort(key=lambda x: x.get('created_at', datetime.min), reverse=True)
    return files[:limit]


def delete_multi_files(uid: str, files_data: list):
    pk = build_user_pk(uid)
    with table.batch_writer() as batch:
        for file_data in files_data:
            response = query_gsi_custom(
                table,
                index_name="gsi_file_id",
                pk_attr="gsi_file_pk",
                pk_value=f"FILE#{file_data['id']}",
            )
            items = response.get("Items", [])
            if items:
                batch.delete_item(Key={"pk": items[0]["pk"], "sk": items[0]["sk"]})


def add_chat_session(uid: str, chat_session_data: dict):
    pk = build_user_pk(uid)
    item = copy.deepcopy(chat_session_data)
    item['pk'] = pk
    item['sk'] = f"CHATSESSION#{chat_session_data['id']}"
    item['entity_type'] = 'chat_session'
    item['created_at'] = to_iso_datetime(chat_session_data.get('created_at')) or datetime.now(timezone.utc).isoformat()
    table.put_item(Item=item)
    return chat_session_data


def get_chat_session(uid: str, app_id: Optional[str] = None):
    pk = build_user_pk(uid)
    response = query_by_prefix(table, pk, "CHATSESSION#", scan_forward=False)
    for item in response.get("Items", []):
        session = convert_decimals(item)
        if app_id and session.get('plugin_id') != app_id:
            continue
        for field in ['pk', 'sk', 'entity_type']:
            session.pop(field, None)
        return session

    return None


def get_chat_session_by_id(uid: str, chat_session_id: str):
    """Get a specific chat session by its ID"""
    pk = build_user_pk(uid)
    response = table.get_item(Key={"pk": pk, "sk": f"CHATSESSION#{chat_session_id}"})
    item = response.get("Item")
    if item:
        session = convert_decimals(item)
        for field in ['pk', 'sk', 'entity_type']:
            session.pop(field, None)
        return session
    return None


def delete_chat_session(uid, chat_session_id):
    pk = build_user_pk(uid)
    table.delete_item(Key={"pk": pk, "sk": f"CHATSESSION#{chat_session_id}"})


def add_message_to_chat_session(uid: str, chat_session_id: str, message_id: str):
    pk = build_user_pk(uid)
    response = table.get_item(Key={"pk": pk, "sk": f"CHATSESSION#{chat_session_id}"})
    item = response.get("Item")
    if not item:
        return
    message_ids = item.get("message_ids", [])
    if message_id not in message_ids:
        message_ids.append(message_id)
    update_payload = build_update_expression({"message_ids": message_ids})
    table.update_item(Key={"pk": pk, "sk": f"CHATSESSION#{chat_session_id}"}, **update_payload)


def add_files_to_chat_session(uid: str, chat_session_id: str, file_ids: List[str]):
    if not file_ids:
        return

    pk = build_user_pk(uid)
    response = table.get_item(Key={"pk": pk, "sk": f"CHATSESSION#{chat_session_id}"})
    item = response.get("Item")
    if not item:
        return
    existing = item.get("file_ids", [])
    for file_id in file_ids:
        if file_id not in existing:
            existing.append(file_id)
    update_payload = build_update_expression({"file_ids": existing})
    table.update_item(Key={"pk": pk, "sk": f"CHATSESSION#{chat_session_id}"}, **update_payload)


def update_chat_session_openai_ids(uid: str, chat_session_id: str, thread_id: str, assistant_id: str):
    """Update OpenAI thread and assistant IDs for a chat session"""
    update_data = {}
    if thread_id:
        update_data['openai_thread_id'] = thread_id
    if assistant_id:
        update_data['openai_assistant_id'] = assistant_id

    if update_data:
        pk = build_user_pk(uid)
        update_payload = build_update_expression(update_data)
        table.update_item(Key={"pk": pk, "sk": f"CHATSESSION#{chat_session_id}"}, **update_payload)
        print(f"Updated session {chat_session_id} with thread {thread_id} and assistant {assistant_id}")


# **************************************
# ********* MIGRATION HELPERS **********
# **************************************


def get_chats_to_migrate(uid: str, target_level: str) -> List[dict]:
    """
    Finds all chat messages that are not at the target protection level by fetching all documents
    and filtering them in memory. This simplifies the code but may be less performant for
    users with a very large number of documents.
    """
    pk = build_user_pk(uid)
    response = query_by_prefix(table, pk, "MSG#")
    to_migrate = []
    for doc in response.get("Items", []):
        doc_data = _normalize_message_item(doc)
        current_level = doc_data.get('data_protection_level', 'standard')
        if target_level != current_level:
            to_migrate.append({'id': doc_data.get('id'), 'type': 'chat'})

    return to_migrate


def migrate_chats_level_batch(uid: str, message_doc_ids: List[str], target_level: str):
    """
    Migrates a batch of chat messages to the target protection level.
    """
    for message_id in message_doc_ids:
        response = query_gsi_custom(
            table,
            index_name="gsi_message_id",
            pk_attr="gsi_message_pk",
            pk_value=f"MSG#{message_id}",
        )
        items = response.get("Items", [])
        if not items:
            print(f"Message {message_id} not found, skipping.")
            continue

        message_data = _normalize_message_item(items[0])
        current_level = message_data.get('data_protection_level', 'standard')

        if current_level == target_level:
            continue

        plain_data = _prepare_message_for_read(message_data, uid)
        plain_text = plain_data.get('text')
        migrated_text = plain_text
        if target_level == 'enhanced':
            if isinstance(plain_text, str):
                migrated_text = encryption.encrypt(plain_text, uid)

        update_data = {'data_protection_level': target_level, 'text': migrated_text}
        update_payload = build_update_expression(update_data)
        table.update_item(Key={"pk": items[0]["pk"], "sk": items[0]["sk"]}, **update_payload)
