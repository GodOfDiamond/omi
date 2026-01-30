import os
import time
from typing import Any, Dict, Optional

import boto3
import requests
from jose import jwt
from jose.exceptions import JWTError

JWKS_CACHE: Dict[str, Dict[str, Any]] = {}
JWKS_CACHE_TTL_SECONDS = 3600


class InvalidCognitoTokenError(Exception):
    pass


def _get_cognito_settings():
    region = os.getenv("COGNITO_REGION") or os.getenv("AWS_REGION")
    user_pool_id = os.getenv("COGNITO_USER_POOL_ID")
    app_client_id = os.getenv("COGNITO_APP_CLIENT_ID")
    if not region or not user_pool_id or not app_client_id:
        raise InvalidCognitoTokenError("Cognito settings not configured")
    issuer = f"https://cognito-idp.{region}.amazonaws.com/{user_pool_id}"
    return region, user_pool_id, app_client_id, issuer


def _get_jwks(issuer: str) -> Dict[str, Any]:
    cached = JWKS_CACHE.get(issuer)
    now = time.time()
    if cached and cached.get("expires_at", 0) > now:
        return cached["keys"]

    jwks_url = f"{issuer}/.well-known/jwks.json"
    response = requests.get(jwks_url, timeout=10)
    response.raise_for_status()
    keys = response.json()
    JWKS_CACHE[issuer] = {"keys": keys, "expires_at": now + JWKS_CACHE_TTL_SECONDS}
    return keys


def _get_public_key(jwks: Dict[str, Any], kid: str):
    for key in jwks.get("keys", []):
        if key.get("kid") == kid:
            return key
    raise InvalidCognitoTokenError("Public key not found for token")


def verify_cognito_jwt(token: str) -> Dict[str, Any]:
    try:
        region, user_pool_id, app_client_id, issuer = _get_cognito_settings()
    except InvalidCognitoTokenError:
        raise
    except Exception as exc:
        raise InvalidCognitoTokenError(str(exc)) from exc

    try:
        header = jwt.get_unverified_header(token)
    except JWTError as exc:
        raise InvalidCognitoTokenError("Invalid token header") from exc

    jwks = _get_jwks(issuer)
    public_key = _get_public_key(jwks, header.get("kid"))

    try:
        payload = jwt.decode(
            token,
            public_key,
            algorithms=[header.get("alg", "RS256")],
            audience=app_client_id,
            issuer=issuer,
        )
    except JWTError as exc:
        raise InvalidCognitoTokenError("Invalid token") from exc

    return payload


def get_cognito_uid(payload: Dict[str, Any]) -> str:
    return payload.get("sub") or payload.get("cognito:username") or payload.get("username")


def get_user_from_cognito(uid: str) -> Optional[dict]:
    region, user_pool_id, _, _ = _get_cognito_settings()
    client = boto3.client("cognito-idp", region_name=region)
    try:
        response = client.admin_get_user(UserPoolId=user_pool_id, Username=uid)
    except client.exceptions.UserNotFoundException:
        return None
    except Exception as exc:
        print(exc)
        return None

    attributes = {item["Name"]: item["Value"] for item in response.get("UserAttributes", [])}
    return {
        "uid": uid,
        "email": attributes.get("email"),
        "email_verified": attributes.get("email_verified") == "true",
        "phone_number": attributes.get("phone_number"),
        "display_name": attributes.get("name") or attributes.get("preferred_username"),
        "photo_url": attributes.get("picture"),
        "disabled": response.get("UserStatus") in {"DISABLED", "ARCHIVED"},
    }
