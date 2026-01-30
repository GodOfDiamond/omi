import os
from dataclasses import dataclass


@dataclass(frozen=True)
class AmplifyConfig:
    region: str
    user_pool_id: str
    app_client_id: str
    cognito_domain: str
    dynamodb_table: str
    s3_speech_profiles: str
    s3_postprocessing: str
    s3_memories_recordings: str
    s3_private_cloud_sync: str
    s3_temporal_sync: str
    s3_app_thumbnails: str
    s3_chat_files: str


def get_amplify_config() -> AmplifyConfig:
    return AmplifyConfig(
        region=os.getenv("AWS_REGION", ""),
        user_pool_id=os.getenv("COGNITO_USER_POOL_ID", ""),
        app_client_id=os.getenv("COGNITO_APP_CLIENT_ID", ""),
        cognito_domain=os.getenv("COGNITO_DOMAIN", ""),
        dynamodb_table=os.getenv("DYNAMODB_TABLE_NAME", "omi-core"),
        s3_speech_profiles=os.getenv("BUCKET_SPEECH_PROFILES", ""),
        s3_postprocessing=os.getenv("BUCKET_POSTPROCESSING", ""),
        s3_memories_recordings=os.getenv("BUCKET_MEMORIES_RECORDINGS", ""),
        s3_private_cloud_sync=os.getenv("BUCKET_PRIVATE_CLOUD_SYNC", ""),
        s3_temporal_sync=os.getenv("BUCKET_TEMPORAL_SYNC_LOCAL", ""),
        s3_app_thumbnails=os.getenv("BUCKET_APP_THUMBNAILS", ""),
        s3_chat_files=os.getenv("BUCKET_CHAT_FILES", ""),
    )
