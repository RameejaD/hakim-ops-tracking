from fastapi import Depends, HTTPException, status
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from jwt import PyJWKClient, decode
from app.core.logging import get_logger
from app.core.config import settings

# Get logger for this module
logger = get_logger(__name__)

# Initialize JWKS client for token validation
JWKS_URL = (
    f"{settings.KEYCLOAK_ISSUER}/realms/{settings.REALM}/protocol/openid-connect/certs"
)
jwks_client = PyJWKClient(JWKS_URL)
bearer_scheme = HTTPBearer()


def decode_token(token: str):
    """
    Decode and validate a JWT token.

    Args:
        token: The JWT token string to validate

    Returns:
        The decoded token payload

    Raises:
        HTTPException: If token validation fails
    """
    try:
        signing_key = jwks_client.get_signing_key_from_jwt(token).key

        payload = decode(
            token,
            signing_key,
            algorithms=settings.OIDC_ALGORITHMS,
            audience=settings.OIDC_AUDIENCES,
            issuer=f"{settings.KEYCLOAK_ISSUER}/realms/{settings.REALM}",
        )
        return payload
    except Exception as e:
        logger.error(f"Token validation failed: {e}")
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=f"Token validation failed: {e}",
        )


def get_current_user(
    credentials: HTTPAuthorizationCredentials = Depends(bearer_scheme),
):
    """
    Dependency to get the current authenticated user from JWT token.

    Args:
        credentials: HTTP Bearer credentials from the request

    Returns:
        The decoded user information from the token
    """
    return decode_token(credentials.credentials)


def get_current_user_with_auth(
    credentials: HTTPAuthorizationCredentials = Depends(bearer_scheme),
):
    """
    Dependency to get the current authenticated user and the Authorization header.

    Args:
        credentials: HTTP Bearer credentials from the request

    Returns:
        Tuple of (user_dict, authorization_header)
    """
    user = decode_token(credentials.credentials)
    auth_header = f"Bearer {credentials.credentials}"
    return user, auth_header
