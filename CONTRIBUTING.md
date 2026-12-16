# Contributing

Run the Release build and tests from [README.md](README.md). For changes to
threading, queue ownership, arithmetic or recovery, also run the sanitizer build.

~~~sh
cmake -S . -B build-check -DCMAKE_BUILD_TYPE=Debug \
  -DMDD_SIM_ENABLE_ASAN=ON -DMDD_SIM_ENABLE_UBSAN=ON
cmake --build build-check -j 4
UBSAN_OPTIONS=halt_on_error=1 ctest --test-dir build-check --output-on-failure
~~~

Report defects through GitHub Issues. Include the revision, OS, compiler,
command, seed, configuration, expected state and observed state. Remove
private data before uploading a recording.

Keep a pull request focused on one behavior. Include a regression test
and update the [protocol](docs/protocol.md) for wire or recovery changes.
Preserve existing field numbers and document how old peers behave.
Format changed C++ files with the repository's clang-format settings.

For performance claims include raw per-run rows, hardware and software
versions, input profile, warmup, measurement interval and trial order.
Compare equivalent input streams. Report failed or excluded trials and why.
The repository maintainer reviews issues and pull requests. Support is
best effort through the public issue tracker.
