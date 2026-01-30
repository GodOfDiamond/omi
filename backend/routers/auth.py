import os
import uuid
import json
import time
import requests
import jwt
from typing import Optional
from urllib.parse import quote
from cryptography.hazmat.primitives import serialization
from jwt.algorithms import RSAAlgorithm
from fastapi import APIRouter, Request, HTTPException, Form
from fastapi.responses import RedirectResponse
from fastapi.templating import Jinja2Templates
import pathlib
from database.redis_db import set_auth_session, get_auth_session, set_auth_code, get_auth_code, delete_auth_code

router = APIRouter(
    prefix="/v1/auth",
    tags=["authentication"],
)

# Set up Jinja2 templates
templates_path = pathlib.Path(__file__).parent.parent / "templates"
templates = Jinja2Templates(directory=str(templates_path))


@router.get("/authorize")
async def auth_authorize(
    request: Request,
    provider: str,  # 'google', 'apple'
    redirect_uri: str,
    state: Optional[str] = None,
):
    """
    User authentication authorization endpoint for the main Omi app
    Supports both initial sign-in and account linking flows
    """
    if provider not in ['google', 'apple']:
        raise HTTPException(status_code=400, detail="Unsupported provider")

    # Store session for auth flow
    session_id = str(uuid.uuid4())
    session_data = {
        'provider': provider,
        'redirect_uri': redirect_uri,
        'state': state,
        'flow_type': 'user_auth',  # Distinguish from app oauth
    }

    # Store in Redis with 5-minute expiration
    set_auth_session(session_id, session_data, 300)

    # Redirect to provider OAuth
    if provider == 'google':
        return await _google_auth_redirect(session_id)
    elif provider == 'apple':
        return await _apple_auth_redirect(session_id)


@router.get("/callback/google")
async def auth_callback_google(
    request: Request,
    code: Optional[str] = None,
    state: Optional[str] = None,
    error: Optional[str] = None,
):
    """
    Google authentication callback handler (GET method)
    """
    if error:
        raise HTTPException(status_code=400, detail=f"Auth error: {error}")

    # Retrieve session
    session_data = get_auth_session(state)
    if not session_data:
        raise HTTPException(status_code=400, detail="Invalid auth session")

    # Exchange code for OAuth credentials
    oauth_credentials = await _exchange_provider_code_for_oauth_credentials('google', code, session_data)

    # Create temporary auth code
    auth_code = str(uuid.uuid4())
    set_auth_code(auth_code, oauth_credentials, 300)

    # Redirect to HTML page that will handle custom scheme redirect
    # This avoids browser security issues with backend->custom scheme redirects
    return templates.TemplateResponse(
        "auth_callback.html",
        {
            "request": request,
            "code": auth_code,
            "state": session_data['state'] or '',
        },
    )


@router.post("/callback/apple")
async def auth_callback_apple_post(
    request: Request,
    code: str = Form(...),
    state: str = Form(...),
    error: Optional[str] = Form(None),
):
    """
    Apple authentication callback handler (POST method)
    Apple uses form_post response_mode, so we need a separate POST endpoint
    """
    if error:
        raise HTTPException(status_code=400, detail=f"Auth error: {error}")

    # Retrieve session
    session_data = get_auth_session(state)
    if not session_data:
        raise HTTPException(status_code=400, detail="Invalid auth session")

    # Exchange code for OAuth credentials
    oauth_credentials = await _exchange_provider_code_for_oauth_credentials('apple', code, session_data)

    # Create temporary auth code
    auth_code = str(uuid.uuid4())
    set_auth_code(auth_code, oauth_credentials, 300)

    # Redirect to HTML page that will handle custom scheme redirect
    # This avoids browser security issues with backend->custom scheme redirects
    return templates.TemplateResponse(
        "auth_callback.html",
        {
            "request": request,
            "code": auth_code,
            "state": session_data['state'] or '',
        },
    )


@router.post("/token")
async def auth_token(
    request: Request,
    grant_type: str = Form(...),
    code: str = Form(...),
    redirect_uri: str = Form(...),
    use_custom_token: bool = Form(False),
):
    """
    Exchange auth code for OAuth credentials
    Used for both initial sign-in and account linking flows

    Args:
        use_custom_token: If True, also return Cognito ID token under custom_token for compatibility.
    """
    if grant_type != 'authorization_code':
        raise HTTPException(status_code=400, detail="Unsupported grant type")

    # Get OAuth credentials from Redis
    oauth_credentials_json = get_auth_code(code)
    if not oauth_credentials_json:
        raise HTTPException(status_code=400, detail="Invalid or expired code")

    # Clean up used code
    delete_auth_code(code)

    try:
        oauth_credentials = json.loads(oauth_credentials_json)
        provider = oauth_credentials.get('provider')
        id_token = oauth_credentials.get('id_token')
        access_token = oauth_credentials.get('access_token')

        response = {
            "provider": provider,
            "id_token": id_token,
            "access_token": access_token,
            "provider_id": oauth_credentials.get('provider_id'),
            "token_type": "Bearer",
            "expires_in": 3600,
        }

        # Generate custom token if requested
        if use_custom_token:
            try:
                custom_token = await _generate_custom_token(provider, id_token, access_token)
                response["custom_token"] = custom_token
            except Exception as e:
                print(f"Error generating custom token: {e}")
                # Don't fail the request, just log and continue without custom token

        return response

    except Exception as e:
        print(f"Error parsing OAuth credentials: {e}")
        raise HTTPException(status_code=400, detail="Invalid OAuth credentials")


async def _google_auth_redirect(session_id: str):
    """
    Redirect to Cognito Hosted UI for Google authentication
    """
    return _cognito_auth_redirect(session_id, identity_provider="Google", callback_path="google")


async def _apple_auth_redirect(session_id: str):
    """
    Redirect to Cognito Hosted UI for Apple authentication
    """
    return _cognito_auth_redirect(session_id, identity_provider="SignInWithApple", callback_path="apple")


def _cognito_auth_redirect(session_id: str, identity_provider: str, callback_path: str):
    cognito_domain = os.getenv('COGNITO_DOMAIN')
    client_id = os.getenv('COGNITO_APP_CLIENT_ID')
    api_base_url = os.getenv('BASE_API_URL')

    if not cognito_domain:
        raise HTTPException(status_code=500, detail="COGNITO_DOMAIN not configured")
    if not client_id:
        raise HTTPException(status_code=500, detail="COGNITO_APP_CLIENT_ID not configured")
    if not api_base_url:
        raise HTTPException(status_code=500, detail="BASE_API_URL not configured")

    callback_url = f"{api_base_url}/v1/auth/callback/{callback_path}"
    cognito_auth_url = (
        f"https://{cognito_domain}/oauth2/authorize?"
        f"client_id={quote(client_id)}&"
        f"redirect_uri={quote(callback_url)}&"
        f"response_type=code&"
        f"scope={quote('openid email profile')}&"
        f"state={quote(session_id)}&"
        f"identity_provider={quote(identity_provider)}"
    )

    return RedirectResponse(url=cognito_auth_url)


async def _exchange_provider_code_for_oauth_credentials(provider: str, code: str, session_data: dict) -> str:
    """
    Exchange Cognito authorization code for OAuth credentials
    """
    return await _exchange_cognito_code_for_oauth_credentials(provider, code)


async def _exchange_cognito_code_for_oauth_credentials(provider: str, code: str) -> str:
    """
    Exchange Cognito authorization code for tokens from Hosted UI.
    """
    cognito_domain = os.getenv('COGNITO_DOMAIN')
    client_id = os.getenv('COGNITO_APP_CLIENT_ID')
    api_base_url = os.getenv('BASE_API_URL')

    if not all([cognito_domain, client_id, api_base_url]):
        raise HTTPException(status_code=500, detail="Cognito OAuth not properly configured")

    callback_url = f"{api_base_url}/v1/auth/callback/{provider}"
    token_url = f"https://{cognito_domain}/oauth2/token"
    token_data = {
        'grant_type': 'authorization_code',
        'client_id': client_id,
        'code': code,
        'redirect_uri': callback_url,
    }

    token_response = requests.post(
        token_url, data=token_data, headers={'Content-Type': 'application/x-www-form-urlencoded'}
    )
    if token_response.status_code != 200:
        print(f"Cognito token exchange failed: {token_response.text}")
        raise HTTPException(status_code=400, detail="Failed to exchange Cognito code")

    token_json = token_response.json()
    id_token = token_json.get('id_token')
    access_token = token_json.get('access_token')

    if not id_token or not access_token:
        raise HTTPException(status_code=400, detail="Invalid Cognito token response")

    oauth_credentials = {
        'provider': provider,
        'id_token': id_token,
        'access_token': access_token,
        'provider_id': provider,
    }

    return json.dumps(oauth_credentials)


async def _generate_custom_token(provider: str, id_token: str, access_token: str = None) -> str:
    """
    For Cognito flows, return the ID token for compatibility with callers expecting a custom token.
    """
    return id_token


def _generate_apple_client_secret(client_id: str, team_id: str, key_id: str, private_key_content: str) -> str:
    """
    Generate Apple client secret JWT as per Apple's requirements
    https://developer.apple.com/documentation/signinwithapplerestapi/generate_and_validate_tokens
    """
    try:
        # Load the private key from PEM content
        private_key = serialization.load_pem_private_key(
            private_key_content.encode('utf-8'),
            password=None,
        )

        # Create the JWT payload
        now = int(time.time())
        payload = {
            'iss': team_id,
            'iat': now,
            'exp': now + 3600,  # Token expires in 1 hour
            'aud': 'https://appleid.apple.com',
            'sub': client_id,
        }

        # Create the JWT headers
        headers = {
            'alg': 'ES256',
            'kid': key_id,
        }

        # Generate the client secret
        client_secret = jwt.encode(payload, private_key, algorithm='ES256', headers=headers)

        return client_secret

    except Exception as e:
        print(f"Error generating Apple client secret: {e}")
        raise HTTPException(status_code=500, detail="Failed to generate Apple client secret")


def _verify_apple_id_token(id_token: str, client_id: str) -> dict:
    """
    Verify Apple ID token and extract user information
    """
    try:
        # Get Apple's public keys
        apple_keys_response = requests.get('https://appleid.apple.com/auth/keys')
        if apple_keys_response.status_code != 200:
            raise Exception("Failed to fetch Apple's public keys")

        apple_keys = apple_keys_response.json()

        # Decode the token header to get the key ID
        unverified_header = jwt.get_unverified_header(id_token)
        key_id = unverified_header.get('kid')

        if not key_id:
            raise Exception("No key ID found in token header")

        # Find the matching public key
        public_key = None
        for key in apple_keys['keys']:
            if key['kid'] == key_id:
                public_key = RSAAlgorithm.from_jwk(key)
                break

        if not public_key:
            raise Exception("No matching public key found")

        # Verify and decode the token
        decoded_token = jwt.decode(
            id_token, public_key, algorithms=['RS256'], audience=client_id, issuer='https://appleid.apple.com'
        )

        return decoded_token

    except Exception as e:
        print(f"Error verifying Apple ID token: {e}")
        raise HTTPException(status_code=400, detail="Invalid Apple ID token")
