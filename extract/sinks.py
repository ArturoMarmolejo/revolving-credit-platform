"""Where raw pages land. HDFS on-prem; a GCS sink would implement the same two methods."""
import os
import subprocess


class LocalSink:
    def __init__(self, root):
        self.root = root

    def write(self, rel_path, text):
        path = os.path.join(self.root, rel_path)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w") as f:
            f.write(text)
        return path


class HdfsSink:
    def __init__(self, root):
        self.root = root.rstrip("/")
        self._made = set()          # folders already created in this run

    def write(self, rel_path, text):
        path = f"{self.root}/{rel_path}"
        folder = os.path.dirname(path)
        if folder not in self._made:
            subprocess.run(["hdfs", "dfs", "-mkdir", "-p", folder], check=True, capture_output=True)
            self._made.add(folder)
        subprocess.run(["hdfs", "dfs", "-put", "-f", "-", path], input=text.encode(), check=True, capture_output=True)
        return path


def make_sink(url):
    if url.startswith("hdfs://") or url.startswith("/") and url.startswith("/bronze"):
        return HdfsSink(url.replace("hdfs://", ""))
    return LocalSink(url)
