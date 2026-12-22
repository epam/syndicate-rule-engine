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
LEGACY_FIELDS = {
    'window_started_at': WINDOW_STARTED_AT,
    'attempts': ATTEMPTS,
    'blocked_until': BLOCKED_UNTIL,
    'expires_at': EXPIRES_AT,
}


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
    for old_field, new_field in LEGACY_FIELDS.items():
        collection.update_many(
            {
                old_field: {'$exists': True},
                new_field: {'$exists': False},
            },
            {'$rename': {old_field: new_field}},
        )
        collection.update_many(
            {
                old_field: {'$exists': True},
                new_field: {'$exists': True},
            },
            {'$unset': {old_field: ''}},
        )
    collection.update_many(
        {BLOCKED_UNTIL: None},
        {'$unset': {BLOCKED_UNTIL: ''}},
    )

    indexes = collection.index_information()
    ttl_index = indexes.get(TTL_INDEX_NAME)
    if ttl_index and ttl_index['key'] == [('expires_at', 1)]:
        collection.drop_index(TTL_INDEX_NAME)
        ttl_index = None
    elif ttl_index and ttl_index['key'] != [(EXPIRES_AT, 1)]:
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
