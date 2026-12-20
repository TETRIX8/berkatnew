# Recovery from the local image cache

Run in a private working directory with Python 3.11+ and Pillow. Mount the service data at /data read-only. Use an isolated worker with no network. Use a read-only database snapshot for large scans when the server is busy.

* Run python cache_photos.py --check for counts. Counts refer to unique full paths of active ads. Missing source files may have a cached rendition.
* Run python cache_photos.py to validate the largest matching WebP for each path and write plan.json. Keep plans and manifests outside Git.
* Mount only /data/src writable. Run python cache_photos.py --apply 3. Check /img at another supported width and open the ad. Confirm the response is a decodable WebP.
* Repeat with --apply 50 while monitoring catalog latency, disk pressure and free space. Pause when latency rises. Avoid concurrent workers. Re-running skips existing paths.
* Verify added.jsonl against the files and run --check again. To roll back, first compare the inode and SHA-256 with each manifest record. Only quarantine unchanged entries from that run. Never delete the original cache.

The worker never retrieves external URLs. A small preview cannot replace missing detail. Originals may still arrive from the authorized feed.

Run tests from the repository root with python tools/test_cache_photos.py and python tools/test_photo_delivery.py.
