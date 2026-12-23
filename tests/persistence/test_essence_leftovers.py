import json

import pytest

from kopf._cogs.configs.diffbase import AnnotationsDiffBaseStorage, \
                                        MultiDiffBaseStorage, StatusDiffBaseStorage
from kopf._cogs.configs.progress import MultiProgressStorage, SmartProgressStorage, \
                                        StatusProgressStorage
from kopf._cogs.structs.bodies import Body
from kopf._cogs.structs.patches import Patch

ALL_STORAGES = [AnnotationsDiffBaseStorage, StatusDiffBaseStorage]


def _stored(storage, essence) -> Body:
    body = Body({})
    patch = Patch()
    storage.store(body=body, patch=patch, essence=essence)
    return Body(dict(patch))


@pytest.mark.parametrize('storage', [
    StatusProgressStorage(),
    StatusProgressStorage(name='my-op'),
    StatusProgressStorage(touch_field='status.elsewhere.dummy'),
    MultiProgressStorage([StatusProgressStorage()]),
    SmartProgressStorage(),
])
def test_status_progress_storage_clears_the_touch_dummy(storage):
    patch = Patch()
    storage.touch(body=Body({}), patch=patch, value='2020-01-01T00:00:00')
    if isinstance(storage, SmartProgressStorage):  # it does not write to the status itself
        patch = Patch({'status': {'kopf': {'dummy': '2020-01-01T00:00:00'}}})
    essence = storage.clear(essence={'spec': {'x': 1}, 'status': dict(patch).get('status', {})})
    assert essence == {'spec': {'x': 1}}


def test_custom_prefix_marker_is_not_in_the_essence():
    storage = AnnotationsDiffBaseStorage(prefix='my-op.example.com')
    body = Body({'metadata': {'annotations': {'note': '1'}}})
    old = storage.build(body=body, extra_fields=['metadata.annotations'])
    patch = Patch()
    storage.store(body=body, patch=patch, essence=old)
    body = Body({'metadata': {'annotations': {'note': '1', **patch.metadata.annotations}}})
    new = storage.build(body=body, extra_fields=['metadata.annotations'])
    assert new == {'metadata': {'annotations': {'note': '1'}}}
    assert storage.fetch(body=body) == new


@pytest.mark.parametrize('annotations, expected', [
    ({'note': '1'}, {'metadata': {'annotations': {'note': '1'}}}),
    ({}, {}),
])
def test_custom_prefix_marker_is_ignored_in_the_stored_essence(annotations, expected):
    storage = AnnotationsDiffBaseStorage(prefix='my-op.example.com')
    marker = {'my-op.example.com/kopf-managed': 'yes'}
    body = _stored(storage, {'metadata': {'annotations': {**annotations, **marker}}})
    assert storage.fetch(body=body) == expected


@pytest.mark.parametrize('cls', ALL_STORAGES)
def test_ignored_fields_are_removed_from_the_stored_essence(cls):
    body = _stored(cls(), {'spec': {'x': 1, 'y': 5}})
    storage = cls(ignored_fields=['spec.y'])
    assert storage.fetch(body=body) == {'spec': {'x': 1}}
    assert MultiDiffBaseStorage([storage]).fetch(body=body) == {'spec': {'x': 1}}


@pytest.mark.parametrize('cls', ALL_STORAGES)
def test_stored_essence_of_only_ignored_fields_is_empty_but_present(cls):
    body = _stored(cls(), {'spec': {'y': 5}})
    storage = cls(ignored_fields=['spec.y'])
    assert storage.fetch(body=body) == {}


@pytest.mark.parametrize('parent', ['text', None, ['a'], 123])
@pytest.mark.parametrize('storage', [
    AnnotationsDiffBaseStorage(),
    StatusDiffBaseStorage(),
    MultiDiffBaseStorage([AnnotationsDiffBaseStorage(), StatusDiffBaseStorage()]),
])
def test_extra_field_under_a_non_mapping_is_skipped(storage, parent):
    body = Body({'spec': {'struct': parent}, 'status': {'struct': parent, 'x': 'y'}})
    essence = storage.build(body=body, extra_fields=[
        'spec.struct.field', 'status.struct.field', 'status.x',
    ])
    assert json.loads(json.dumps(essence)) == {'spec': {'struct': parent}, 'status': {'x': 'y'}}
