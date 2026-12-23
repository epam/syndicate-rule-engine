from modular_sdk.models.pynamongo.attributes import (
    MongoTTLAttribute,
    MongoUTCDateTimeAttribute,
)
from pymongo.database import Database
from pynamodb.attributes import NumberAttribute, UnicodeAttribute

from helpers.constants import Env
from helpers.log_helper import get_logger
from models import BaseModel

_LOG = get_logger(__name__)

COLLECTION_NAME = 'SRELoginAttempts'
ID = '_id'
WINDOW_STARTED_AT = 'ws'
ATTEMPTS = 'a'
BLOCKED_UNTIL = 'bu'
EXPIRES_AT = 'ea'
TTL_INDEX_NAME = 'login_attempts_ttl'


class LoginAttempt(BaseModel):
    class Meta:
        table_name = COLLECTION_NAME
        region = Env.AWS_REGION.get()

    id = UnicodeAttribute(hash_key=True, attr_name=ID)
    window_started_at = MongoUTCDateTimeAttribute(attr_name=WINDOW_STARTED_AT)
    attempts = NumberAttribute(attr_name=ATTEMPTS)
    blocked_until = MongoUTCDateTimeAttribute(
        attr_name=BLOCKED_UNTIL,
        null=True,
    )
    expires_at = MongoTTLAttribute(attr_name=EXPIRES_AT)


def create_login_attempts_indexes(db: Database) -> tuple[str, ...]:
    collection = db.get_collection(COLLECTION_NAME)
    indexes = collection.index_information()
    ttl_index = indexes.get(TTL_INDEX_NAME)
    if ttl_index and ttl_index['key'] != [(EXPIRES_AT, 1)]:
        raise RuntimeError(
            f'Unexpected index definition for {TTL_INDEX_NAME}: '
            f'{ttl_index["key"]}'
        )

    if ttl_index is None:
        _LOG.info('Creating TTL index for SRELoginAttempts')
        collection.create_index(
            EXPIRES_AT,
            expireAfterSeconds=0,
            name=TTL_INDEX_NAME,
        )
    return (TTL_INDEX_NAME,)
