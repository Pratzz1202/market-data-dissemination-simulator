#include <filesystem>
#include <fstream>
#include <iostream>
#include <string>

#include "common/logging.h"
#include "common/recording.h"
#include "tests/test_util.h"

namespace {

struct ScopedTempFile {
  explicit ScopedTempFile(const std::string& name)
      : path((std::filesystem::temp_directory_path() / name).string()) {}
  ~ScopedTempFile() {
    std::error_code ec;
    std::filesystem::remove(path, ec);
  }
  std::string path;
};

int TestEmptyAndHeaderOnlyRecordingsFail() {
  const ScopedTempFile empty("mdd_empty_" + mdd::common::ToString(mdd::common::NowNs()) +
                             ".record");
  {
    std::ofstream out(empty.path, std::ios::binary);
  }
  mdd::common::RecordReader reader;
  CHECK(reader.Open(empty.path, nullptr));
  CHECK(!reader.Next().has_value());
  CHECK(reader.Failed());
  CHECK(!reader.Verified());

  const ScopedTempFile valid_empty("mdd_valid_empty_" +
                                   mdd::common::ToString(mdd::common::NowNs()) + ".record");
  mdd::common::Recorder recorder;
  CHECK(recorder.Open(valid_empty.path, nullptr));
  CHECK(recorder.Close());
  CHECK(reader.Open(valid_empty.path, nullptr));
  CHECK(!reader.Next().has_value());
  CHECK(!reader.Failed());
  CHECK(reader.Verified());
  return 0;
}

}  // namespace

int main() {
  if (TestEmptyAndHeaderOnlyRecordingsFail() != 0) return 1;
  std::cout << "test_recording passed\n";
  return 0;
}
