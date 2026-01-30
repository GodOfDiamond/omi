import argparse
from datetime import datetime, timezone
from typing import Optional

import firebase_admin
from firebase_admin import credentials, firestore

from database.dynamodb_client import build_conversation_sk, build_memory_sk, build_message_sk, build_user_pk, get_table


def _init_firestore():
    if firebase_admin._apps:
        return
    firebase_admin.initialize_app()


def _to_iso(value):
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).isoformat()
    return value


def _to_ts(value):
    if isinstance(value, datetime):
        return int(value.timestamp())
    return None


def migrate_user(uid: str):
    _init_firestore()
    fs_db = firestore.client()
    table = get_table()

    user_ref = fs_db.collection("users").document(uid)
    user_snapshot = user_ref.get()
    if not user_snapshot.exists:
        print(f"User {uid} not found.")
        return

    user_data = user_snapshot.to_dict()
    user_data["pk"] = build_user_pk(uid)
    user_data["sk"] = "PROFILE"
    user_data["entity_type"] = "user_profile"
    table.put_item(Item=user_data)

    _migrate_conversations(table, user_ref, uid)
    _migrate_memories(table, user_ref, uid)
    _migrate_messages(table, user_ref, uid)


def _migrate_conversations(table, user_ref, uid: str):
    conversations_ref = user_ref.collection("conversations")
    for doc in conversations_ref.stream():
        data = doc.to_dict()
        created_at_ts = _to_ts(data.get("created_at")) or int(datetime.now(timezone.utc).timestamp())
        data["pk"] = build_user_pk(uid)
        data["sk"] = build_conversation_sk(created_at_ts, data["id"])
        data["gsi_pk"] = f"CONV#{data['id']}"
        data["gsi_sk"] = build_user_pk(uid)
        data["entity_type"] = "conversation"
        data["created_at_ts"] = created_at_ts
        data["created_at"] = _to_iso(data.get("created_at")) or datetime.now(timezone.utc).isoformat()
        data["started_at"] = _to_iso(data.get("started_at"))
        data["finished_at"] = _to_iso(data.get("finished_at"))
        data["updated_at"] = _to_iso(data.get("updated_at"))
        structured = data.get("structured", {})
        if isinstance(structured, dict):
            data["structured_category"] = structured.get("category")
        table.put_item(Item=data)

        photos_ref = doc.reference.collection("photos")
        for photo_doc in photos_ref.stream():
            photo_data = photo_doc.to_dict()
            photo_data["pk"] = build_user_pk(uid)
            photo_data["sk"] = f"CONVPHOTO#{data['id']}#{photo_data.get('id', photo_doc.id)}"
            photo_data["entity_type"] = "conversation_photo"
            photo_data["conversation_id"] = data["id"]
            table.put_item(Item=photo_data)


def _migrate_memories(table, user_ref, uid: str):
    memories_ref = user_ref.collection("memories")
    for doc in memories_ref.stream():
        data = doc.to_dict()
        created_at_ts = _to_ts(data.get("created_at")) or int(datetime.now(timezone.utc).timestamp())
        data["pk"] = build_user_pk(uid)
        data["sk"] = build_memory_sk(created_at_ts, data["id"])
        data["entity_type"] = "memory"
        data["created_at_ts"] = created_at_ts
        data["created_at"] = _to_iso(data.get("created_at")) or datetime.now(timezone.utc).isoformat()
        data["gsi_memory_pk"] = f"MEM#{data['id']}"
        data["gsi_memory_sk"] = build_user_pk(uid)
        if data.get("conversation_id"):
            data["gsi_pk"] = f"CONV#{data['conversation_id']}"
            data["gsi_sk"] = build_memory_sk(created_at_ts, data["id"])
        if data.get("category"):
            data["gsi_category_pk"] = f"USER#{uid}#CAT#{data['category']}"
            data["gsi_category_sk"] = build_memory_sk(created_at_ts, data["id"])
        table.put_item(Item=data)


def _migrate_messages(table, user_ref, uid: str):
    messages_ref = user_ref.collection("messages")
    for doc in messages_ref.stream():
        data = doc.to_dict()
        created_at_ts = _to_ts(data.get("created_at")) or int(datetime.now(timezone.utc).timestamp())
        data["pk"] = build_user_pk(uid)
        data["sk"] = build_message_sk(created_at_ts, data["id"])
        data["entity_type"] = "chat_message"
        data["created_at_ts"] = created_at_ts
        data["created_at"] = _to_iso(data.get("created_at")) or datetime.now(timezone.utc).isoformat()
        data["gsi_message_pk"] = f"MSG#{data['id']}"
        data["gsi_message_sk"] = build_user_pk(uid)
        table.put_item(Item=data)


def main():
    parser = argparse.ArgumentParser(description="Migrate Firestore user data to DynamoDB.")
    parser.add_argument("--uid", required=True, help="User ID to migrate")
    args = parser.parse_args()
    migrate_user(args.uid)


if __name__ == "__main__":
    main()
