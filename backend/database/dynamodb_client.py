import os
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Dict, Iterable, List, Optional

import boto3
from boto3.dynamodb.conditions import Attr, Key

DEFAULT_TABLE_NAME = "omi-core"


@dataclass(frozen=True)
class DynamoKey:
    partition_key: str
    sort_key: str


def _parse_datetime(value: Any) -> Optional[datetime]:
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc)
    if isinstance(value, (int, float, Decimal)):
        return datetime.fromtimestamp(float(value), tz=timezone.utc)
    if isinstance(value, str):
        try:
            if value.endswith("Z"):
                value = value.replace("Z", "+00:00")
            return datetime.fromisoformat(value)
        except ValueError:
            return None
    return None


def to_iso_datetime(value: Any) -> Optional[str]:
    dt = _parse_datetime(value)
    if not dt:
        return None
    return dt.astimezone(timezone.utc).isoformat()


def to_epoch_seconds(value: Any) -> Optional[int]:
    dt = _parse_datetime(value)
    if not dt:
        return None
    return int(dt.timestamp())


def coerce_datetime_fields(data: Dict[str, Any], fields: Iterable[str]) -> Dict[str, Any]:
    if not data:
        return data
    for field in fields:
        if field in data:
            parsed = _parse_datetime(data[field])
            if parsed:
                data[field] = parsed
    return data


def convert_decimals(value: Any) -> Any:
    if isinstance(value, list):
        return [convert_decimals(item) for item in value]
    if isinstance(value, dict):
        return {key: convert_decimals(val) for key, val in value.items()}
    if isinstance(value, Decimal):
        if value % 1 == 0:
            return int(value)
        return float(value)
    return value


def get_dynamodb_resource():
    region = os.getenv("AWS_REGION")
    if region:
        return boto3.resource("dynamodb", region_name=region)
    return boto3.resource("dynamodb")


def get_table():
    table_name = os.getenv("DYNAMODB_TABLE_NAME", DEFAULT_TABLE_NAME)
    return get_dynamodb_resource().Table(table_name)


def build_user_pk(uid: str) -> str:
    return f"USER#{uid}"


def build_conversation_sk(created_at_ts: int, conversation_id: str) -> str:
    return f"CONV#{created_at_ts:010d}#{conversation_id}"


def build_memory_sk(created_at_ts: int, memory_id: str) -> str:
    return f"MEM#{created_at_ts:010d}#{memory_id}"


def build_message_sk(created_at_ts: int, message_id: str) -> str:
    return f"MSG#{created_at_ts:010d}#{message_id}"


def build_chat_session_sk(chat_session_id: str) -> str:
    return f"CHATSESSION#{chat_session_id}"


def build_photo_sk(conversation_id: str, photo_id: str) -> str:
    return f"CONVPHOTO#{conversation_id}#{photo_id}"


def build_user_profile_key(uid: str) -> DynamoKey:
    return DynamoKey(partition_key=build_user_pk(uid), sort_key="PROFILE")


def build_conversation_key(uid: str, created_at_ts: int, conversation_id: str) -> DynamoKey:
    return DynamoKey(partition_key=build_user_pk(uid), sort_key=build_conversation_sk(created_at_ts, conversation_id))


def build_memory_key(uid: str, created_at_ts: int, memory_id: str) -> DynamoKey:
    return DynamoKey(partition_key=build_user_pk(uid), sort_key=build_memory_sk(created_at_ts, memory_id))


def build_message_key(uid: str, created_at_ts: int, message_id: str) -> DynamoKey:
    return DynamoKey(partition_key=build_user_pk(uid), sort_key=build_message_sk(created_at_ts, message_id))


def build_chat_session_key(uid: str, chat_session_id: str) -> DynamoKey:
    return DynamoKey(partition_key=build_user_pk(uid), sort_key=build_chat_session_sk(chat_session_id))


def build_photo_key(uid: str, conversation_id: str, photo_id: str) -> DynamoKey:
    return DynamoKey(partition_key=build_user_pk(uid), sort_key=build_photo_sk(conversation_id, photo_id))


def query_by_prefix(
    table,
    pk: str,
    sk_prefix: str,
    limit: Optional[int] = None,
    exclusive_start_key: Optional[Dict[str, Any]] = None,
    scan_forward: bool = True,
    filter_expression=None,
) -> Dict[str, Any]:
    kwargs: Dict[str, Any] = {
        "KeyConditionExpression": Key("pk").eq(pk) & Key("sk").begins_with(sk_prefix),
        "ScanIndexForward": scan_forward,
    }
    if limit:
        kwargs["Limit"] = limit
    if exclusive_start_key:
        kwargs["ExclusiveStartKey"] = exclusive_start_key
    if filter_expression is not None:
        kwargs["FilterExpression"] = filter_expression
    return table.query(**kwargs)


def query_gsi(
    table,
    index_name: str,
    pk_value: str,
    sk_condition=None,
    filter_expression=None,
    limit: Optional[int] = None,
    scan_forward: bool = True,
):
    key_expr = Key("gsi_pk").eq(pk_value)
    if sk_condition is not None:
        key_expr = key_expr & sk_condition
    kwargs: Dict[str, Any] = {
        "IndexName": index_name,
        "KeyConditionExpression": key_expr,
        "ScanIndexForward": scan_forward,
    }
    if filter_expression is not None:
        kwargs["FilterExpression"] = filter_expression
    if limit:
        kwargs["Limit"] = limit
    return table.query(**kwargs)


def query_gsi_custom(
    table,
    index_name: str,
    pk_attr: str,
    pk_value: str,
    sk_attr: Optional[str] = None,
    sk_condition=None,
    filter_expression=None,
    limit: Optional[int] = None,
    scan_forward: bool = True,
):
    key_expr = Key(pk_attr).eq(pk_value)
    if sk_condition is not None and sk_attr:
        key_expr = key_expr & sk_condition
    kwargs: Dict[str, Any] = {
        "IndexName": index_name,
        "KeyConditionExpression": key_expr,
        "ScanIndexForward": scan_forward,
    }
    if filter_expression is not None:
        kwargs["FilterExpression"] = filter_expression
    if limit:
        kwargs["Limit"] = limit
    return table.query(**kwargs)


def filter_contains(field_name: str, values: List[Any]):
    return Attr(field_name).is_in(values)


def build_update_expression(update_data: Dict[str, Any]):
    if not update_data:
        return {}

    set_expressions = []
    remove_expressions = []
    expression_attribute_names: Dict[str, str] = {}
    expression_attribute_values: Dict[str, Any] = {}

    for idx, (field, value) in enumerate(update_data.items()):
        parts = field.split(".")
        name_tokens = []
        for part_idx, part in enumerate(parts):
            name_key = f"#f{idx}_{part_idx}"
            expression_attribute_names[name_key] = part
            name_tokens.append(name_key)
        field_path = ".".join(name_tokens)

        if value is None:
            remove_expressions.append(field_path)
            continue

        value_key = f":v{idx}"
        expression_attribute_values[value_key] = value
        set_expressions.append(f"{field_path} = {value_key}")

    update_expression_parts = []
    if set_expressions:
        update_expression_parts.append("SET " + ", ".join(set_expressions))
    if remove_expressions:
        update_expression_parts.append("REMOVE " + ", ".join(remove_expressions))

    update_expression = " ".join(update_expression_parts)
    result = {
        "UpdateExpression": update_expression,
        "ExpressionAttributeNames": expression_attribute_names,
    }
    if expression_attribute_values:
        result["ExpressionAttributeValues"] = expression_attribute_values
    return result
