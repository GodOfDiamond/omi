from typing import Optional
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
import os

import boto3

from utils.cognito import get_cognito_uid, verify_cognito_jwt

router = APIRouter()


class UserCredentials(BaseModel):
    email: str
    password: str
    name: Optional[str] = None


@router.post("/v1/signup")
def sign_up(credentials: UserCredentials):
    try:
        client_id = os.getenv("COGNITO_APP_CLIENT_ID")
        region = os.getenv("COGNITO_REGION") or os.getenv("AWS_REGION")
        if not client_id:
            raise HTTPException(status_code=500, detail="Cognito client ID not configured")
        client = boto3.client("cognito-idp", region_name=region)
        response = client.sign_up(
            ClientId=client_id,
            Username=credentials.email,
            Password=credentials.password,
            UserAttributes=[{"Name": "email", "Value": credentials.email}],
        )
        if credentials.name:
            user_pool_id = os.getenv("COGNITO_USER_POOL_ID")
            if user_pool_id:
                client.admin_update_user_attributes(
                    UserPoolId=user_pool_id,
                    Username=credentials.email,
                    UserAttributes=[{"Name": "name", "Value": credentials.name}],
                )
        return {
            "status": "ok",
            "message": "User created successfully",
            "uid": response.get("UserSub"),
        }
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@router.post("/v1/signin")
def sign_in(credentials: UserCredentials):
    try:
        client_id = os.getenv("COGNITO_APP_CLIENT_ID")
        region = os.getenv("COGNITO_REGION") or os.getenv("AWS_REGION")
        if not client_id:
            raise HTTPException(status_code=500, detail="Cognito client ID not configured")
        client = boto3.client("cognito-idp", region_name=region)
        auth_response = client.initiate_auth(
            ClientId=client_id,
            AuthFlow="USER_PASSWORD_AUTH",
            AuthParameters={"USERNAME": credentials.email, "PASSWORD": credentials.password},
        )
        result = auth_response.get("AuthenticationResult", {})
        id_token = result.get("IdToken")
        if not id_token:
            raise HTTPException(status_code=401, detail="Invalid credentials")
        decoded_token = verify_cognito_jwt(id_token)
        expires_in = result.get("ExpiresIn")
        access_token = result.get("AccessToken")
        refresh_token = result.get("RefreshToken")
        uid = get_cognito_uid(decoded_token)
        return {
            "status": "ok",
            "token": id_token,
            "uid": uid,
            "name": credentials.name,
            "access_token": access_token,
            "refresh_token": refresh_token,
            "expires_in": expires_in,
        }
    except Exception as e:
        print("error authenticating", e)
        raise HTTPException(status_code=400, detail=str(e))
