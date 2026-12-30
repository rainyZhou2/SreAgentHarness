import hashlib
import io
import tarfile
import tempfile
import unittest
from pathlib import Path

from vmlab import images


class BundleTest(unittest.TestCase):
    tag = "local.test/harness:r1"
    config = b'{"os":"linux","architecture":"arm64"}'
    digest = hashlib.sha256(config).hexdigest()

    def bundle(self, entries):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "bundle.tar"
            with tarfile.open(path, "w") as archive:
                for name, data in entries:
                    info = tarfile.TarInfo(name)
                    info.size = len(data)
                    archive.addfile(info, io.BytesIO(data))
            return images.identity(path, self.tag)

    def test_bind_tag_to_unique_config_and_reject_corruption(self):
        name = "blobs/sha256/" + self.digest
        record = '{"RepoTags":["%s"],"Config":"%s"}' % (self.tag, name)
        manifest = ("manifest.json", ("[" + record + "]").encode())
        config = (name, self.config)
        self.assertEqual(self.bundle([manifest, config]), "sha256:" + self.digest)
        for entries in [[manifest, (name, b"tampered")], [manifest, config, config], [manifest, manifest, config],
                        [("manifest.json", b'[]'), config], [("manifest.json", f'[{record},{record}]'.encode()), config]]:
            with self.assertRaises(ValueError):
                self.bundle(entries)

    def test_mismatched_import_or_running_image(self):
        expected = "sha256:" + self.digest
        manifest = "local.test/harness@sha256:" + "a" * 64
        status = dict(id=expected, repoTags=[self.tag], repoDigests=[manifest])
        imported = images.imported(status, self.tag, expected)
        images.check(dict(image=self.tag, image_id=manifest), self.tag, imported)
        for changed in [dict(status, repoTags=[]), dict(status, id=manifest)]:
            with self.assertRaises(ValueError):
                images.imported(changed, self.tag, expected)
        for image, digest in [(self.tag, "stale"), ("latest", expected)]:
            with self.assertRaises(ValueError):
                images.check(dict(image=image, image_id=digest), self.tag, imported)
