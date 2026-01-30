import copy
from datetime import datetime, timezone
from typing import List, Optional, Dict, Any

from boto3.dynamodb.conditions import Key

from database.dynamodb_client import (
    build_memory_sk,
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
from utils import encryption
from .helpers import set_data_protection_level, prepare_for_write, prepare_for_read

memories_collection = 'memories'
users_collection = 'users'
memory_date_fields = ['created_at', 'updated_at']
table = get_table()


def _normalize_memory_item(item: Dict[str, Any]) -> Dict[str, Any]:
    normalized = convert_decimals(item)
    for field in [
        'pk',
        'sk',
        'gsi_pk',
        'gsi_sk',
        'gsi_category_pk',
        'gsi_category_sk',
        'gsi_memory_pk',
        'gsi_memory_sk',
        'entity_type',
        'created_at_ts',
    ]:
        normalized.pop(field, None)
    return coerce_datetime_fields(normalized, memory_date_fields)


# *********************************
# ******* ENCRYPTION HELPERS ******
# *********************************


def _encrypt_memory_data(memory_data: Dict[str, Any], uid: str) -> Dict[str, Any]:
    data = copy.deepcopy(memory_data)

    if 'content' in data and isinstance(data['content'], str):
        data['content'] = encryption.encrypt(data['content'], uid)
    return data


def _decrypt_memory_data(memory_data: Dict[str, Any], uid: str) -> Dict[str, Any]:
    data = copy.deepcopy(memory_data)

    if 'content' in data and isinstance(data['content'], str):
        try:
            data['content'] = encryption.decrypt(data['content'], uid)
        except Exception:
            pass
    return data


def _prepare_data_for_write(data: Dict[str, Any], uid: str, level: str) -> Dict[str, Any]:
    if level == 'enhanced':
        return _encrypt_memory_data(data, uid)
    return data


def _prepare_memory_for_read(memory_data: Optional[Dict[str, Any]], uid: str) -> Optional[Dict[str, Any]]:
    if not memory_data:
        return None

    level = memory_data.get('data_protection_level')
    if level == 'enhanced':
        return _decrypt_memory_data(memory_data, uid)

    return memory_data


def _query_memories(
    uid: str,
    limit: int,
    offset: int,
    start_date: Optional[datetime] = None,
    end_date: Optional[datetime] = None,
    filter_expression=None,
):
    pk = build_user_pk(uid)
    start_ts = to_epoch_seconds(start_date) if start_date else None
    end_ts = to_epoch_seconds(end_date) if end_date else None

    if start_ts is not None or end_ts is not None:
        if start_ts is None:
            start_ts = 0
        if end_ts is None:
            end_ts = int(datetime.now(timezone.utc).timestamp())
        start_key = build_memory_sk(start_ts, "")
        end_key = build_memory_sk(end_ts, "zzz")
        key_expression = Key("pk").eq(pk) & Key("sk").between(start_key, end_key)
        query_kwargs = {"KeyConditionExpression": key_expression, "ScanIndexForward": False}
    else:
        query_kwargs = {
            "KeyConditionExpression": Key("pk").eq(pk) & Key("sk").begins_with("MEM#"),
            "ScanIndexForward": False,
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
    return [_normalize_memory_item(item) for item in sliced]


# *****************************
# ********** CRUD *************
# *****************************


@prepare_for_read(decrypt_func=_prepare_memory_for_read)
def get_memories(
    uid: str,
    limit: int = 100,
    offset: int = 0,
    categories: List[str] = [],
    start_date: Optional[datetime] = None,
    end_date: Optional[datetime] = None,
):
    print('get_memories db', uid, limit, offset, categories, start_date, end_date)
    memories = []

    if categories:
        for category in categories:
            response = query_gsi_custom(
                table,
                index_name="gsi_memory_category",
                pk_attr="gsi_category_pk",
                pk_value=f"USER#{uid}#CAT#{category}",
                scan_forward=False,
            )
            memories.extend(response.get("Items", []))
        memories = [item for item in memories if item.get("entity_type") == "memory"]
        memories = [_normalize_memory_item(item) for item in memories]
        if start_date or end_date:
            start_ts = to_epoch_seconds(start_date) if start_date else 0
            end_ts = to_epoch_seconds(end_date) if end_date else int(datetime.now(timezone.utc).timestamp())
            memories = [
                memory for memory in memories if start_ts <= to_epoch_seconds(memory.get("created_at")) <= end_ts
            ]
    else:
        memories = _query_memories(uid, limit, offset, start_date, end_date)

    print("get_memories", len(memories))
    result = [memory for memory in memories if memory.get('user_review') is not False]
    result.sort(
        key=lambda x: (
            x.get('scoring', 0),
            to_epoch_seconds(x.get('created_at')) or 0,
        ),
        reverse=True,
    )
    return result[offset : offset + limit]


@prepare_for_read(decrypt_func=_prepare_memory_for_read)
def get_user_public_memories(uid: str, limit: int = 100, offset: int = 0):
    print('get_public_memories', limit, offset)
    memories = _query_memories(uid, limit, offset)
    public_memories = [memory for memory in memories if memory.get('visibility', 'public') == 'public']
    public_memories.sort(
        key=lambda x: (
            x.get('scoring', 0),
            to_epoch_seconds(x.get('created_at')) or 0,
        ),
        reverse=True,
    )
    return public_memories[offset : offset + limit]


@prepare_for_read(decrypt_func=_prepare_memory_for_read)
def get_non_filtered_memories(uid: str, limit: int = 100, offset: int = 0):
    print('get_non_filtered_memories', uid, limit, offset)
    return _query_memories(uid, limit, offset)


@set_data_protection_level(data_arg_name='data')
@prepare_for_write(data_arg_name='data', prepare_func=_prepare_data_for_write)
def create_memory(uid: str, data: dict):
    created_at_ts = to_epoch_seconds(data.get('created_at')) or int(datetime.now(timezone.utc).timestamp())
    item = copy.deepcopy(data)
    item['pk'] = build_user_pk(uid)
    item['sk'] = build_memory_sk(created_at_ts, data['id'])
    item['entity_type'] = 'memory'
    item['created_at_ts'] = created_at_ts
    item['created_at'] = to_iso_datetime(data.get('created_at')) or datetime.now(timezone.utc).isoformat()
    item['gsi_memory_pk'] = f"MEM#{data['id']}"
    item['gsi_memory_sk'] = build_user_pk(uid)
    if data.get('conversation_id'):
        item['gsi_pk'] = f"CONV#{data['conversation_id']}"
        item['gsi_sk'] = build_memory_sk(created_at_ts, data['id'])
    if data.get('category'):
        item['gsi_category_pk'] = f"USER#{uid}#CAT#{data['category']}"
        item['gsi_category_sk'] = build_memory_sk(created_at_ts, data['id'])
    table.put_item(Item=item)
    item.clear()


@set_data_protection_level(data_arg_name='data')
@prepare_for_write(data_arg_name='data', prepare_func=_prepare_data_for_write)
def save_memories(uid: str, data: List[dict]):
    if not data:
        return

    with table.batch_writer() as batch:
        for memory in data:
            created_at_ts = to_epoch_seconds(memory.get('created_at')) or int(datetime.now(timezone.utc).timestamp())
            item = copy.deepcopy(memory)
            item['pk'] = build_user_pk(uid)
            item['sk'] = build_memory_sk(created_at_ts, memory['id'])
            item['entity_type'] = 'memory'
            item['created_at_ts'] = created_at_ts
            item['created_at'] = to_iso_datetime(memory.get('created_at')) or datetime.now(timezone.utc).isoformat()
            item['gsi_memory_pk'] = f"MEM#{memory['id']}"
            item['gsi_memory_sk'] = build_user_pk(uid)
            if memory.get('conversation_id'):
                item['gsi_pk'] = f"CONV#{memory['conversation_id']}"
                item['gsi_sk'] = build_memory_sk(created_at_ts, memory['id'])
            if memory.get('category'):
                item['gsi_category_pk'] = f"USER#{uid}#CAT#{memory['category']}"
                item['gsi_category_sk'] = build_memory_sk(created_at_ts, memory['id'])
            batch.put_item(Item=item)


def delete_memories(uid: str):
    pk = build_user_pk(uid)
    response = query_by_prefix(table, pk, "MEM#")
    items = response.get("Items", [])
    if not items:
        return
    with table.batch_writer() as batch:
        for item in items:
            batch.delete_item(Key={"pk": item["pk"], "sk": item["sk"]})


@prepare_for_read(decrypt_func=_prepare_memory_for_read)
def get_memory(uid: str, memory_id: str):
    response = query_gsi_custom(
        table,
        index_name="gsi_memory_id",
        pk_attr="gsi_memory_pk",
        pk_value=f"MEM#{memory_id}",
    )
    items = response.get("Items", [])
    if not items:
        return None
    return _normalize_memory_item(items[0])


def get_memories_by_ids(uid: str, memory_ids: List[str]) -> List[dict]:
    """
    Batch fetch multiple memories by their IDs.
    """
    if not memory_ids:
        return []

    memories = []
    for memory_id in memory_ids:
        response = query_gsi_custom(
            table,
            index_name="gsi_memory_id",
            pk_attr="gsi_memory_pk",
            pk_value=f"MEM#{memory_id}",
        )
        items = response.get("Items", [])
        if not items:
            continue
        memory_data = _normalize_memory_item(items[0])
        memory_data = _prepare_memory_for_read(memory_data, uid)
        if memory_data:
            memories.append(memory_data)

    return memories


def review_memory(uid: str, memory_id: str, value: bool):
    response = query_gsi_custom(
        table,
        index_name="gsi_memory_id",
        pk_attr="gsi_memory_pk",
        pk_value=f"MEM#{memory_id}",
    )
    items = response.get("Items", [])
    if not items:
        return
    item = items[0]
    update_payload = build_update_expression({'reviewed': True, 'user_review': value})
    if update_payload.get("UpdateExpression"):
        table.update_item(Key={"pk": item["pk"], "sk": item["sk"]}, **update_payload)
