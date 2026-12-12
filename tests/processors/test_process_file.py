import json
import tempfile
from unittest.mock import MagicMock, patch

from django.db import OperationalError
from django.test import SimpleTestCase, TransactionTestCase, override_settings
from ocdskit.exceptions import UnknownFormatError
from ocdskit.util import Format
from psycopg.errors import ProgramLimitExceeded

from process.exceptions import EmptyFormatError, TooLargeError, UnsupportedFormatError
from process.management.commands.file_worker import _batched, callback, process_file, set_data_type
from process.models import (
    CollectionFile,
    CollectionNote,
    CompiledRelease,
    Data,
    PackageData,
    ProcessingStep,
    Record,
    Release,
)
from tests.fixtures import collection


class DetectFormatTests(TransactionTestCase):
    def test_empty_format(self):
        source = collection()
        source.save()

        collection_file = CollectionFile(collection=source, filename="tests/fixtures/detect-format_empty.json")

        with self.assertRaisesRegex(
            EmptyFormatError,
            r"^Empty format 'empty package' for file tests/fixtures/detect-format_empty\.json \(id: {id}\)\.$",
        ):
            set_data_type(source, collection_file)

        self.assertEqual(source.data_type, {})

    def test_unsupported_format(self):
        source = collection()
        source.save()

        collection_file = CollectionFile(collection=source, filename="tests/fixtures/detect-format_versioned.json")

        with self.assertRaisesRegex(
            UnsupportedFormatError,
            r"^Unsupported format 'versioned release' for file tests/fixtures/detect-format_versioned.json "
            r"\(id: {id}\). Must be one of: compiled release, record package, release package\.$",
        ):
            set_data_type(source, collection_file)

        self.assertEqual(source.data_type, {})

    def test_unknown_format(self):
        source = collection()
        source.save()

        collection_file = CollectionFile(collection=source, filename="tests/fixtures/detect-format_object.json")

        with self.assertRaisesRegex(UnknownFormatError, r"^top-level JSON value is a non-OCDS object$"):
            set_data_type(source, collection_file)

        self.assertEqual(source.data_type, {})

    def test_file_not_found(self):
        source = collection()
        source.save()

        collection_file = CollectionFile(collection=source, filename="tests/fixtures/detect-format_nonexistent.json")

        with self.assertRaises(FileNotFoundError) as e:
            set_data_type(collection_file.collection, collection_file)

        self.assertEqual(
            str(e.exception), "[Errno 2] No such file or directory: 'tests/fixtures/detect-format_nonexistent.json'"
        )


class ProcessFileTests(TransactionTestCase):
    fixtures = ["tests/fixtures/complete_db.json"]

    def test_happy_day(self):
        collection_file = CollectionFile.objects.get(pk=1)
        collection_file.filename = "tests/fixtures/collection_file.json"
        collection_file.save()

        Release.objects.filter(collection_file=collection_file).delete()
        CollectionFile.objects.get(pk=3).delete()

        collection_file = CollectionFile.objects.select_related("collection").get(pk=1)
        upgraded_collection_file_id = process_file(collection_file)

        upgraded_collection_file = CollectionFile.objects.get(pk=upgraded_collection_file_id)

        self.assertEqual(upgraded_collection_file.filename, collection_file.filename)
        self.assertEqual(upgraded_collection_file.filename, "tests/fixtures/collection_file.json")
        self.assertEqual(upgraded_collection_file.collection.parent.id, collection_file.collection.id)

        self.assertEqual(PackageData.objects.filter(release__collection_file=collection_file).distinct().count(), 1)
        self.assertEqual(
            PackageData.objects.filter(release__collection_file=upgraded_collection_file).distinct().count(), 1
        )

        self.assertEqual(Release.objects.filter(collection_file=collection_file).count(), 100)
        self.assertEqual(Release.objects.filter(collection_file=upgraded_collection_file).count(), 100)

        self.assertEqual(upgraded_collection_file.filename, "tests/fixtures/collection_file.json")
        self.assertEqual(upgraded_collection_file.filename, "tests/fixtures/collection_file.json")
        self.assertEqual(upgraded_collection_file.filename, "tests/fixtures/collection_file.json")
        self.assertEqual(upgraded_collection_file.filename, "tests/fixtures/collection_file.json")


class BatchedTests(SimpleTestCase):
    def test_batched(self):
        items = [("a", 10), ("b", 10), ("c", 50), ("d", 10), ("e", 10), ("f", 10)]
        for max_count, max_bytes, expected in (
            (2, 1000, [["a", "b"], ["c", "d"], ["e", "f"]]),
            (1000, 30, [["a", "b"], ["c"], ["d", "e", "f"]]),
            (2, 30, [["a", "b"], ["c"], ["d", "e"], ["f"]]),
        ):
            with self.subTest(max_count=max_count, max_bytes=max_bytes):
                self.assertEqual(list(_batched(items, max_count, max_bytes)), expected)


class ProcessFileTooLargeTests(TransactionTestCase):
    @patch("process.management.commands.file_worker.MAX_BATCH_BYTES", 100_000)
    def test_too_large(self):
        source = collection()
        source.data_type = {"format": Format.release_package, "concatenated": False, "array": False}
        source.save()

        # A release over the maximum, after a release under it, in a file larger than ijson's buffer (64 KB).
        releases = [{"ocid": "ocds-aaa111", "id": "1"}, {"ocid": "ocds-aaa111", "id": "2", "x": "x" * 300_000}]
        with tempfile.NamedTemporaryFile("w", suffix=".json") as f:
            json.dump({"releases": releases}, f)
            f.flush()

            collection_file = CollectionFile(collection=source, filename=f.name)
            collection_file.save()

            with self.assertRaises(TooLargeError):
                process_file(collection_file)

    @patch("process.management.commands.file_worker.MAX_BATCH_BYTES", 100_000)
    def test_whitespace(self):
        source = collection()
        source.data_type = {"format": Format.release_package, "concatenated": False, "array": False}
        source.save()

        # A release under the maximum when compact, but over it in the file.
        releases = [{"ocid": "ocds-aaa111", "id": "1", "x": ["x"] * 10_000}]
        with tempfile.NamedTemporaryFile("w", suffix=".json") as f:
            json.dump({"releases": releases}, f, indent=100)
            f.flush()

            collection_file = CollectionFile(collection=source, filename=f.name)
            collection_file.save()

            process_file(collection_file)

        self.assertEqual(Release.objects.filter(collection_file=collection_file).count(), 1)


@override_settings(DEDUPLICATE_DATA=False)
class ProcessFileWithoutDeduplicationTests(TransactionTestCase):
    def test_bulk_store_release_package(self):
        for index, batch_size in enumerate((1, 30, 1000)):
            with self.subTest(batch_size=batch_size), override_settings(BULK_CREATE_BATCH_SIZE=batch_size):
                source = collection()
                source.data_version = f"2001-01-0{index + 1} 00:00:00"
                source.data_type = {"format": Format.release_package, "concatenated": False, "array": True}
                source.save()

                collection_file = CollectionFile(collection=source, filename="tests/fixtures/collection_file.json")
                collection_file.save()

                process_file(collection_file)

                releases = Release.objects.filter(collection_file=collection_file).select_related("data")
                package_data_ids = {release.package_data_id for release in releases}
                data_ids = {release.data_id for release in releases}

                self.assertEqual(releases.count(), 100)
                self.assertEqual(len(package_data_ids), 1)
                self.assertEqual(len(data_ids), 100)
                self.assertTrue(len({release.data.data["ocid"] for release in releases}), 100)

                package_data = PackageData.objects.get(pk=next(iter(package_data_ids)))

                self.assertEqual(releases.filter(package_data=package_data).count(), 100)
                self.assertNotIn("releases", package_data.data)

    def test_bulk_store_record_package(self):
        source = collection()
        source.data_type = {"format": Format.record_package, "concatenated": False, "array": True}
        source.save()

        collection_file = CollectionFile(collection=source, filename="tests/fixtures/record_package.json")
        collection_file.save()

        process_file(collection_file)

        records = Record.objects.filter(collection_file=collection_file)

        self.assertEqual(records.count(), 2)
        self.assertEqual(PackageData.objects.count(), 1)
        self.assertEqual(Data.objects.count(), 2)
        self.assertEqual(set(records.values_list("ocid", flat=True)), {"ocds-aaa111", "ocds-bbb222"})

        package_data = PackageData.objects.get()

        self.assertEqual(records.filter(package_data=package_data).count(), 2)
        self.assertNotIn("records", package_data.data)

    def test_bulk_store_compiled_release(self):
        source = collection()
        source.data_type = {"format": Format.compiled_release, "concatenated": True, "array": False}
        source.save()

        collection_file = CollectionFile(collection=source, filename="tests/fixtures/compiled_release.json")
        collection_file.save()

        process_file(collection_file)

        compiled_releases = CompiledRelease.objects.filter(collection_file=collection_file)

        self.assertEqual(compiled_releases.count(), 2)
        self.assertEqual(PackageData.objects.count(), 0)
        self.assertEqual(Data.objects.count(), 2)
        self.assertEqual(set(compiled_releases.values_list("ocid", flat=True)), {"ocds-aaa111", "ocds-bbb222"})


class CallbackTests(TransactionTestCase):
    fixtures = ["tests/fixtures/complete_db.json"]

    @patch("process.management.commands.file_worker.publish")
    @patch("process.management.commands.file_worker.ack")
    @patch("process.management.commands.file_worker.process_file")
    def test_skips_file_too_large(self, process_file, ack, publish):
        collection_file = CollectionFile.objects.select_related("collection").get(pk=1)

        # The wrapped error PostgreSQL raises for a jsonb value that is too large to store.
        error = OperationalError("total size of jsonb array elements exceeds the maximum of 268435455 bytes")
        error.__cause__ = ProgramLimitExceeded()

        for side_effect in (error, TooLargeError("300000000 bytes exceeds the maximum of 268435456 bytes")):
            with self.subTest(side_effect=side_effect):
                ack.reset_mock()
                CollectionNote.objects.all().delete()

                ProcessingStep.objects.create(
                    name=ProcessingStep.Name.LOAD,
                    collection=collection_file.collection,
                    collection_file=collection_file,
                )
                process_file.side_effect = side_effect

                client_state = MagicMock()
                channel = MagicMock()
                method = MagicMock(delivery_tag=1)
                input_message = {
                    "collection_id": collection_file.collection_id,
                    "collection_file_id": collection_file.pk,
                }

                # The callback returns instead of raising, so the worker keeps running.
                callback(client_state, channel, method, MagicMock(), input_message)

                ack.assert_called_once_with(client_state, channel, 1)
                self.assertFalse(
                    ProcessingStep.objects.filter(
                        name=ProcessingStep.Name.LOAD, collection_file=collection_file
                    ).exists()
                )
                self.assertTrue(
                    CollectionNote.objects.filter(
                        collection=collection_file.collection,
                        code=CollectionNote.Level.ERROR,
                        note=f"{collection_file.filename} is too large to store",
                    ).exists()
                )
