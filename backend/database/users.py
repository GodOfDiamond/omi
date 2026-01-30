from datetime import datetime, timezone
from typing import Optional

from boto3.dynamodb.conditions import Attr, Key

from database.dynamodb_client import (
    build_update_expression,
    build_user_pk,
    build_user_profile_key,
    convert_decimals,
    get_table,
    query_by_prefix,
    to_iso_datetime,
)
from models.users import Subscription, PlanType, SubscriptionStatus
from utils.subscription import get_default_basic_subscription
from ._client import document_id_from_seed

table = get_table()


def _profile_key(uid: str):
    key = build_user_profile_key(uid)
    return {"pk": key.partition_key, "sk": key.sort_key}


def _person_sk(person_id: str) -> str:
    return f"PERSON#{person_id}"


def _task_integration_sk(app_key: str) -> str:
    return f"TASKINT#{app_key}"


def _integration_sk(app_key: str) -> str:
    return f"INTEGRATION#{app_key}"


def _analytics_sk(rating_type: str, doc_id: str) -> str:
    return f"ANALYTICS#{rating_type}#{doc_id}"


def is_exists_user(uid: str):
    user_ref = table.get_item(Key=_profile_key(uid))
    return 'Item' in user_ref


def get_user_profile(uid: str) -> dict:
    """Gets the full user profile document."""
    response = table.get_item(Key=_profile_key(uid))
    if 'Item' in response:
        item = convert_decimals(response['Item'])
        for field in ['pk', 'sk', 'entity_type']:
            item.pop(field, None)
        return item
    return {}


def get_user_store_recording_permission(uid: str):
    user_data = get_user_profile(uid)
    return user_data.get('store_recording_permission', False)


def set_user_store_recording_permission(uid: str, value: bool):
    update_payload = build_update_expression({'store_recording_permission': value})
    table.update_item(Key=_profile_key(uid), **update_payload)


def get_user_private_cloud_sync_enabled(uid: str) -> bool:
    """Check if user has private cloud sync enabled."""
    user_data = get_user_profile(uid)
    return user_data.get('private_cloud_sync_enabled', True)


def set_user_private_cloud_sync_enabled(uid: str, value: bool):
    """Enable or disable private cloud sync for a user."""
    update_payload = build_update_expression({'private_cloud_sync_enabled': value})
    table.update_item(Key=_profile_key(uid), **update_payload)


def create_person(uid: str, data: dict):
    item = data.copy()
    item['pk'] = build_user_pk(uid)
    item['sk'] = _person_sk(data['id'])
    item['entity_type'] = 'person'
    item['created_at'] = to_iso_datetime(data.get('created_at')) or datetime.now(timezone.utc).isoformat()
    table.put_item(Item=item)
    return data


def get_person(uid: str, person_id: str):
    response = table.get_item(Key={"pk": build_user_pk(uid), "sk": _person_sk(person_id)})
    item = response.get('Item')
    if not item:
        return None
    data = convert_decimals(item)
    for field in ['pk', 'sk', 'entity_type']:
        data.pop(field, None)
    return data


def get_people(uid: str):
    response = query_by_prefix(table, build_user_pk(uid), "PERSON#")
    people = []
    for item in response.get("Items", []):
        data = convert_decimals(item)
        for field in ['pk', 'sk', 'entity_type']:
            data.pop(field, None)
        people.append(data)
    return people


def get_person_by_name(uid: str, name: str):
    response = query_by_prefix(
        table,
        build_user_pk(uid),
        "PERSON#",
        filter_expression=Attr("name").eq(name),
    )
    items = response.get("Items", [])
    if items:
        data = convert_decimals(items[0])
        for field in ['pk', 'sk', 'entity_type']:
            data.pop(field, None)
        return data
    return None


def get_people_by_ids(uid: str, person_ids: list[str]):
    if not person_ids:
        return []
    people = []
    for person_id in person_ids:
        person = get_person(uid, person_id)
        if person:
            people.append(person)
    return people


def update_person(uid: str, person_id: str, name: str):
    update_payload = build_update_expression({'name': name, 'updated_at': datetime.now(timezone.utc).isoformat()})
    table.update_item(Key={"pk": build_user_pk(uid), "sk": _person_sk(person_id)}, **update_payload)


def delete_person(uid: str, person_id: str):
    table.delete_item(Key={"pk": build_user_pk(uid), "sk": _person_sk(person_id)})


def add_person_speech_sample(
    uid: str, person_id: str, sample_path: str, transcript: Optional[str] = None, max_samples: int = 5
) -> bool:
    """
    Append speech sample path to person's speech_samples list.
    """
    person_data = get_person(uid, person_id)
    if not person_data:
        return False

    samples = person_data.get('speech_samples', [])
    if len(samples) >= max_samples:
        return False
    samples.append(sample_path)
    update_data = {
        'speech_samples': samples,
        'updated_at': datetime.now(timezone.utc).isoformat(),
    }

    if transcript is not None:
        transcripts = person_data.get('speech_sample_transcripts', [])
        existing_sample_count = len(samples) - 1
        if len(transcripts) < existing_sample_count:
            transcripts.extend([''] * (existing_sample_count - len(transcripts)))
        transcripts.append(transcript)
        update_data['speech_sample_transcripts'] = transcripts
        update_data['speech_samples_version'] = 3

    update_payload = build_update_expression(update_data)
    table.update_item(Key={"pk": build_user_pk(uid), "sk": _person_sk(person_id)}, **update_payload)
    return True


def get_person_speech_samples_count(uid: str, person_id: str) -> int:
    person_data = get_person(uid, person_id)
    if not person_data:
        return 0
    return len(person_data.get('speech_samples', []))


def remove_person_speech_sample(uid: str, person_id: str, sample_path: str) -> bool:
    person_data = get_person(uid, person_id)
    if not person_data:
        return False

    samples = person_data.get('speech_samples', [])
    transcripts = person_data.get('speech_sample_transcripts', [])

    try:
        idx = samples.index(sample_path)
    except ValueError:
        return False

    samples.pop(idx)
    if idx < len(transcripts):
        transcripts.pop(idx)

    update_payload = build_update_expression(
        {
            'speech_samples': samples,
            'speech_sample_transcripts': transcripts,
            'updated_at': datetime.now(timezone.utc).isoformat(),
        }
    )
    table.update_item(Key={"pk": build_user_pk(uid), "sk": _person_sk(person_id)}, **update_payload)
    return True


def set_person_speaker_embedding(uid: str, person_id: str, embedding: list) -> bool:
    person_data = get_person(uid, person_id)
    if not person_data:
        return False

    update_payload = build_update_expression(
        {
            'speaker_embedding': embedding,
            'updated_at': datetime.now(timezone.utc).isoformat(),
        }
    )
    table.update_item(Key={"pk": build_user_pk(uid), "sk": _person_sk(person_id)}, **update_payload)
    return True


def get_person_speaker_embedding(uid: str, person_id: str) -> Optional[list]:
    person_data = get_person(uid, person_id)
    if not person_data:
        return None
    return person_data.get('speaker_embedding')


def set_person_speech_sample_transcript(uid: str, person_id: str, sample_index: int, transcript: str) -> bool:
    person_data = get_person(uid, person_id)
    if not person_data:
        return False

    samples = person_data.get('speech_samples', [])
    transcripts = person_data.get('speech_sample_transcripts', [])

    if sample_index < 0 or sample_index >= len(samples):
        return False

    while len(transcripts) < len(samples):
        transcripts.append('')

    transcripts[sample_index] = transcript

    update_payload = build_update_expression(
        {
            'speech_sample_transcripts': transcripts,
            'updated_at': datetime.now(timezone.utc).isoformat(),
        }
    )
    table.update_item(Key={"pk": build_user_pk(uid), "sk": _person_sk(person_id)}, **update_payload)
    return True


def update_person_speech_samples_after_migration(
    uid: str,
    person_id: str,
    samples: list,
    transcripts: list,
    version: int,
    speaker_embedding: Optional[list] = None,
) -> bool:
    person_data = get_person(uid, person_id)
    if not person_data:
        return False

    update_data = {
        'speech_samples': samples,
        'speech_sample_transcripts': transcripts,
        'speech_samples_version': version,
        'updated_at': datetime.now(timezone.utc).isoformat(),
        'speaker_embedding': speaker_embedding,
    }
    update_payload = build_update_expression(update_data)
    table.update_item(Key={"pk": build_user_pk(uid), "sk": _person_sk(person_id)}, **update_payload)
    return True


def clear_person_speaker_embedding(uid: str, person_id: str) -> bool:
    person_data = get_person(uid, person_id)
    if not person_data:
        return False

    update_payload = build_update_expression(
        {'speaker_embedding': None, 'updated_at': datetime.now(timezone.utc).isoformat()}
    )
    table.update_item(Key={"pk": build_user_pk(uid), "sk": _person_sk(person_id)}, **update_payload)
    return True


def update_person_speech_samples_version(uid: str, person_id: str, version: int) -> bool:
    person_data = get_person(uid, person_id)
    if not person_data:
        return False

    update_payload = build_update_expression(
        {
            'speech_samples_version': version,
            'updated_at': datetime.now(timezone.utc).isoformat(),
        }
    )
    table.update_item(Key={"pk": build_user_pk(uid), "sk": _person_sk(person_id)}, **update_payload)
    return True


def delete_user_data(uid: str):
    pk = build_user_pk(uid)
    response = table.query(KeyConditionExpression=Key("pk").eq(pk))
    items = response.get("Items", [])
    if not items:
        return {'status': 'error', 'message': 'User not found'}

    with table.batch_writer() as batch:
        for item in items:
            batch.delete_item(Key={"pk": item["pk"], "sk": item["sk"]})

    return {'status': 'ok', 'message': 'Account deleted successfully'}


# **************************************
# ************* Analytics **************
# **************************************


def set_conversation_summary_rating_score(uid: str, conversation_id: str, value: int):
    doc_id = document_id_from_seed('memory_summary' + conversation_id)
    item = {
        'pk': 'ANALYTICS',
        'sk': _analytics_sk('memory_summary', doc_id),
        'id': doc_id,
        'memory_id': conversation_id,
        'uid': uid,
        'value': value,
        'created_at': datetime.now(timezone.utc).isoformat(),
        'type': 'memory_summary',
        'entity_type': 'analytics',
    }
    table.put_item(Item=item)


def get_conversation_summary_rating_score(conversation_id: str):
    doc_id = document_id_from_seed('memory_summary' + conversation_id)
    response = table.get_item(Key={'pk': 'ANALYTICS', 'sk': _analytics_sk('memory_summary', doc_id)})
    if 'Item' in response:
        item = convert_decimals(response['Item'])
        for field in ['pk', 'sk', 'entity_type']:
            item.pop(field, None)
        return item
    return None


def get_all_ratings(rating_type: str = 'memory_summary'):
    response = query_by_prefix(table, 'ANALYTICS', f"ANALYTICS#{rating_type}#")
    ratings = []
    for item in response.get("Items", []):
        data = convert_decimals(item)
        for field in ['pk', 'sk', 'entity_type']:
            data.pop(field, None)
        ratings.append(data)
    return ratings


def set_chat_message_rating_score(uid: str, message_id: str, value: int, reason: str = None):
    """
    Store chat message rating/feedback.
    """
    doc_id = document_id_from_seed('chat_message' + message_id)
    data = {
        'pk': 'ANALYTICS',
        'sk': _analytics_sk('chat_message', doc_id),
        'id': doc_id,
        'message_id': message_id,
        'uid': uid,
        'value': value,
        'created_at': datetime.now(timezone.utc).isoformat(),
        'type': 'chat_message',
        'entity_type': 'analytics',
    }
    if reason:
        data['reason'] = reason
    table.put_item(Item=data)


# **************************************
# ************** Payments **************
# **************************************


def get_stripe_connect_account_id(uid: str):
    user_data = get_user_profile(uid)
    return user_data.get('stripe_account_id', None)


def set_stripe_connect_account_id(uid: str, account_id: str):
    update_payload = build_update_expression({'stripe_account_id': account_id})
    table.update_item(Key=_profile_key(uid), **update_payload)


def set_paypal_payment_details(uid: str, data: dict):
    update_payload = build_update_expression({'paypal_details': data})
    table.update_item(Key=_profile_key(uid), **update_payload)


def get_paypal_payment_details(uid: str):
    user_data = get_user_profile(uid)
    return user_data.get('paypal_details', None)


def set_default_payment_method(uid: str, payment_method_id: str):
    update_payload = build_update_expression({'default_payment_method': payment_method_id})
    table.update_item(Key=_profile_key(uid), **update_payload)


def get_default_payment_method(uid: str):
    user_data = get_user_profile(uid)
    return user_data.get('default_payment_method', None)


def get_stripe_customer_id(uid: str) -> Optional[str]:
    user_data = get_user_profile(uid)
    return user_data.get('stripe_customer_id')


def set_stripe_customer_id(uid: str, customer_id: str):
    update_payload = build_update_expression({'stripe_customer_id': customer_id})
    table.update_item(Key=_profile_key(uid), **update_payload)


def get_user_by_stripe_customer_id(customer_id: str):
    response = table.scan(FilterExpression=Attr('stripe_customer_id').eq(customer_id) & Attr('sk').eq('PROFILE'))
    items = response.get("Items", [])
    if items:
        user_dict = convert_decimals(items[0])
        user_dict['uid'] = user_dict.get('pk', '').replace('USER#', '')
        return user_dict
    return None


def update_user_subscription(uid: str, subscription_data: dict):
    """Updates the user's subscription information, removing dynamic fields before storing."""
    subscription_data_to_store = subscription_data.copy()
    subscription_data_to_store.pop('features', None)
    subscription_data_to_store.pop('limits', None)

    update_payload = build_update_expression({'subscription': subscription_data_to_store})
    table.update_item(Key=_profile_key(uid), **update_payload)


# **************************************
# ********* Data Protection ************
# **************************************


def get_data_protection_level(uid: str) -> str:
    """
    Get the user's data protection level.
    """
    user_data = get_user_profile(uid)
    return user_data.get('data_protection_level', 'enhanced')


def set_data_protection_level(uid: str, level: str) -> None:
    """
    Set the user's data protection level.
    """
    if level not in ['enhanced', 'e2ee']:
        raise ValueError("Invalid data protection level. Only 'enhanced' or 'e2ee' are supported.")
    update_payload = build_update_expression({'data_protection_level': level})
    table.update_item(Key=_profile_key(uid), **update_payload)


def set_migration_status(uid: str, target_level: str):
    """Sets the migration status on the user's profile."""
    migration_status = {
        'target_level': target_level,
        'status': 'in_progress',
        'started_at': datetime.now(timezone.utc).isoformat(),
    }
    update_payload = build_update_expression({'migration_status': migration_status})
    table.update_item(Key=_profile_key(uid), **update_payload)


def finalize_migration(uid: str, target_level: str):
    """Atomically sets the new protection level and removes the migration status field."""
    update_payload = build_update_expression({'data_protection_level': target_level, 'migration_status': None})
    table.update_item(Key=_profile_key(uid), **update_payload)


# **************************************
# ************* Language ***************
# **************************************


def get_user_language_preference(uid: str) -> str:
    user_data = get_user_profile(uid)
    return user_data.get('language', '')


def set_user_language_preference(uid: str, language: str) -> None:
    update_payload = build_update_expression({'language': language})
    table.update_item(Key=_profile_key(uid), **update_payload)


def get_user_subscription(uid: str) -> Subscription:
    """Gets the user's subscription, creating a default free one if it doesn't exist."""
    user_data = get_user_profile(uid)
    if 'subscription' in user_data:
        sub_data = user_data['subscription']
        if sub_data.get('plan') == 'free':
            sub_data['plan'] = PlanType.basic.value
            update_user_subscription(uid, sub_data)
        return Subscription(**sub_data)

    default_subscription = get_default_basic_subscription()
    sub_to_store = default_subscription.dict()
    sub_to_store.pop('features', None)
    sub_to_store.pop('limits', None)
    update_user_subscription(uid, sub_to_store)
    return default_subscription


def get_user_training_data_opt_in(uid: str) -> Optional[dict]:
    user_data = get_user_profile(uid)
    return user_data.get('training_data_opt_in', None)


def set_user_training_data_opt_in(uid: str, status: str):
    update_payload = build_update_expression(
        {
            'training_data_opt_in': {
                'status': status,
                'requested_at': datetime.now(timezone.utc).isoformat(),
            }
        }
    )
    table.update_item(Key=_profile_key(uid), **update_payload)


def get_user_valid_subscription(uid: str) -> Optional[Subscription]:
    subscription = get_user_subscription(uid)
    if subscription.plan == PlanType.basic:
        return subscription if subscription.status == SubscriptionStatus.active else None

    if subscription.current_period_end:
        period_end_dt = datetime.fromtimestamp(subscription.current_period_end, tz=timezone.utc)
        if period_end_dt >= datetime.now(timezone.utc):
            return subscription

    return get_default_basic_subscription()


# **************************************
# ******** Task Integrations ***********
# **************************************


def get_task_integrations(uid: str) -> dict:
    integrations = {}
    response = query_by_prefix(table, build_user_pk(uid), "TASKINT#")
    for doc in response.get("Items", []):
        data = convert_decimals(doc)
        app_key = data['sk'].replace('TASKINT#', '')
        for field in ['pk', 'sk', 'entity_type']:
            data.pop(field, None)
        integrations[app_key] = data
    return integrations


def get_task_integration(uid: str, app_key: str) -> Optional[dict]:
    response = table.get_item(Key={"pk": build_user_pk(uid), "sk": _task_integration_sk(app_key)})
    item = response.get('Item')
    if item:
        data = convert_decimals(item)
        for field in ['pk', 'sk', 'entity_type']:
            data.pop(field, None)
        return data
    return None


def set_task_integration(uid: str, app_key: str, data: dict) -> None:
    data = data.copy()
    data['updated_at'] = datetime.now(timezone.utc).isoformat()
    item = get_task_integration(uid, app_key)
    if not item:
        data['created_at'] = datetime.now(timezone.utc).isoformat()

    item = data
    item['pk'] = build_user_pk(uid)
    item['sk'] = _task_integration_sk(app_key)
    item['entity_type'] = 'task_integration'
    table.put_item(Item=item)


def delete_task_integration(uid: str, app_key: str) -> bool:
    item = get_task_integration(uid, app_key)
    if not item:
        return False

    user_data = get_user_profile(uid)
    is_default = user_data.get('default_task_integration') == app_key

    table.delete_item(Key={"pk": build_user_pk(uid), "sk": _task_integration_sk(app_key)})

    if is_default:
        update_payload = build_update_expression({'default_task_integration': None})
        table.update_item(Key=_profile_key(uid), **update_payload)

    return True


def get_default_task_integration(uid: str) -> Optional[str]:
    user_data = get_user_profile(uid)
    return user_data.get('default_task_integration')


def set_default_task_integration(uid: str, app_key: str) -> None:
    update_payload = build_update_expression({'default_task_integration': app_key})
    table.update_item(Key=_profile_key(uid), **update_payload)


# **************************************
# ******** Integrations ********
# **************************************


def get_integration(uid: str, app_key: str) -> Optional[dict]:
    response = table.get_item(Key={"pk": build_user_pk(uid), "sk": _integration_sk(app_key)})
    item = response.get('Item')
    if item:
        data = convert_decimals(item)
        for field in ['pk', 'sk', 'entity_type']:
            data.pop(field, None)
        return data
    return None


def set_integration(uid: str, app_key: str, data: dict) -> None:
    data = data.copy()
    data['updated_at'] = datetime.now(timezone.utc).isoformat()
    item = get_integration(uid, app_key)
    if not item:
        data['created_at'] = datetime.now(timezone.utc).isoformat()

    item = data
    item['pk'] = build_user_pk(uid)
    item['sk'] = _integration_sk(app_key)
    item['entity_type'] = 'integration'
    table.put_item(Item=item)


def delete_integration(uid: str, app_key: str) -> bool:
    item = get_integration(uid, app_key)
    if not item:
        return False
    table.delete_item(Key={"pk": build_user_pk(uid), "sk": _integration_sk(app_key)})
    return True


def get_calendar_integration(uid: str, app_key: str) -> Optional[dict]:
    return get_integration(uid, app_key)


def set_calendar_integration(uid: str, app_key: str, data: dict) -> None:
    return set_integration(uid, app_key, data)


def delete_calendar_integration(uid: str, app_key: str) -> bool:
    return delete_integration(uid, app_key)


# **************************************
# ***** Transcription Preferences ******
# **************************************


def get_user_transcription_preferences(uid: str) -> dict:
    user_data = get_user_profile(uid)
    prefs = user_data.get('transcription_preferences', {})
    return {
        'single_language_mode': prefs.get('single_language_mode', False),
        'vocabulary': prefs.get('vocabulary', []),
    }


def set_user_transcription_preferences(uid: str, single_language_mode: bool = None, vocabulary: list = None) -> None:
    update_data = {}

    if single_language_mode is not None:
        update_data['transcription_preferences.single_language_mode'] = single_language_mode

    if vocabulary is not None:
        update_data['transcription_preferences.vocabulary'] = vocabulary[:100]

    if update_data:
        update_payload = build_update_expression(update_data)
        table.update_item(Key=_profile_key(uid), **update_payload)
