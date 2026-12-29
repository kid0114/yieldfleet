"""Deterministic virtual storage with explicit content and namespace barriers."""

import copy


class DiskError(Exception):
    """A virtual storage operation could not be completed."""


class Disk:
    """A byte-addressed disk whose crash images are ordinary JSON values.

    Content barriers preserve bytes; directory barriers preserve names. History
    records both delayed writeback and permitted early writeback outcomes at
    individual storage boundaries. Recovery never reuses a live Disk instance.
    """

    def __init__(self, image=None, record=False):
        encoded = {} if image is None else image.get("files", {})
        self.files = {name: bytes.fromhex(value) for name, value in encoded.items()}
        self.stable = dict(self.files)
        self.synced = dict(self.files)
        self.record = record
        self.history = []
        self.bytes_written = 0
        self.fsyncs = 0
        self.replay_records = 0
        self.peak_bytes = self.disk_bytes
        self.boundary = 0
        if record:
            self._capture("initial")

    @property
    def disk_bytes(self):
        return sum(len(data) for data in self.files.values())

    def names(self, prefix=""):
        return sorted(name for name in self.files if name.startswith(prefix))

    def exists(self, name):
        return name in self.files

    def read(self, name):
        try:
            return self.files[name]
        except KeyError:
            raise DiskError("missing file: " + name) from None

    def write(self, name, data):
        self._validate(name, data)
        self.files[name] = data
        self.bytes_written += len(data)
        self._capture("write:" + name)

    def append(self, name, data):
        self._validate(name, data)
        self.files[name] = self.files.get(name, b"") + data
        self.bytes_written += len(data)
        self._capture("append:" + name)

    def truncate(self, name, length):
        if name not in self.files or length < 0 or length > len(self.files[name]):
            raise DiskError("invalid truncation")
        self.files[name] = self.files[name][:length]
        self._capture("truncate:" + name)

    def remove(self, name):
        self.files.pop(name, None)
        self.synced.pop(name, None)
        self._capture("remove:" + name)

    def rename(self, source, destination):
        if source not in self.files:
            raise DiskError("missing rename source")
        self.files[destination] = self.files.pop(source)
        self.synced.pop(destination, None)
        if source in self.synced:
            self.synced[destination] = self.synced.pop(source)
        self._capture("rename:" + source + ":" + destination)

    def fsync(self, name):
        if name not in self.files:
            raise DiskError("missing fsync target")
        self.synced[name] = self.files[name]
        if name in self.stable:
            self.stable[name] = self.files[name]
        self.fsyncs += 1
        self._capture("fsync:" + name)

    def fsync_dir(self):
        self.stable = {
            name: self.synced.get(name, b"") for name in self.files
        }
        self.fsyncs += 1
        self._capture("fsync_dir")

    def image(self, durable=True):
        source = self.stable if durable else self.files
        return {"files": {name: data.hex() for name, data in sorted(source.items())}}

    def metrics(self):
        return {
            "bytes": self.bytes_written,
            "disk_bytes": self.disk_bytes,
            "peak_bytes": self.peak_bytes,
            "fsyncs": self.fsyncs,
            "replay_records": self.replay_records,
        }

    def _validate(self, name, data):
        if not isinstance(name, str) or not name or "/" in name or "\\" in name:
            raise DiskError("file names must be flat")
        if not isinstance(data, bytes):
            raise DiskError("writes require bytes")

    def _capture(self, label):
        self.boundary += 1
        self.peak_bytes = max(self.peak_bytes, self.disk_bytes)
        if not self.record:
            return
        images = [("delayed", dict(self.stable))]
        early = dict(self.stable)
        for name, data in self.files.items():
            if name in self.synced:
                early[name] = self.synced[name]
            elif name not in early:
                early[name] = b""
            old = early.get(name, b"")
            if data.startswith(old) and len(data) > len(old):
                early[name] = data[:len(old) + (len(data) - len(old)) // 2]
        if label.startswith("rename:"):
            source = label.split(":")[1]
            early.pop(source, None)
        if early != self.stable:
            images.append(("early-prefix", early))
        for mode, files in images:
            self.history.append({
                "boundary": self.boundary,
                "label": label,
                "mode": mode,
                "image": {"files": {
                    name: data.hex() for name, data in sorted(files.items())
                }},
            })

    def history_since(self, index):
        return copy.deepcopy(self.history[index:])
